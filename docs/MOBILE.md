# Mobile (iOS & Android)

`warpsync-uniffi` (UniFFI 0.28) bundles SQLite (WAL + FTS5) and a Tokio runtime for iOS and Android.

## Release Artifacts

Each [Release](https://github.com/eddiew/warpsync/releases) ships `SHA256SUMS.txt` and:

| Platform | Artifact | Target |
| --- | --- | --- |
| iOS | `WarpSyncFFI.xcframework.zip` + `warpsync_uniffi.swift` | iOS 16.0+ (`arm64` device + simulator) |
| Android | `WarpSyncAndroidJniLibs.zip` + `warpsync_uniffi.kt` | minSdk 24 (`arm64-v8a`, `armeabi-v7a`, `x86_64`, 16 KB aligned) |

## iOS (Swift)

Link `WarpSyncFFI.xcframework` (**Do Not Embed**), `warpsync_uniffi.swift`, `libc++`, `Security`, and `SystemConfiguration`:

```ruby
Pod::Spec.new do |s|
  s.name                = 'WarpSyncBridge'
  s.version             = '0.5.0'
  s.platforms           = { :ios => '16.0' }
  s.static_framework    = true
  s.libraries           = 'c++'
  s.frameworks          = 'Security', 'SystemConfiguration'
  s.vendored_frameworks = 'Frameworks/WarpSyncFFI.xcframework'
  s.source_files        = 'Generated/warpsync_uniffi.swift', 'WarpSyncBridge.swift'
end
```

Full tested example: [bindings/swift/smoke_test.swift](../bindings/swift/smoke_test.swift).

```swift
import Foundation

final class TaskObserver: QueryObserver {
    func onRows(rowsJson: String) {
        DispatchQueue.main.async { print("Tasks:", rowsJson) }
    }
}

let client = try WarpSyncMobileClient.openLocal(
    options: MobileLocalOptions(
        dbPath: dbURL.path,
        schemaJson: schemaJson,
        sliceTables: ["workspace": ["tasks"]],
        readPoolSize: 2
    )
)

let cached = try client.queryJson(
    sql: "SELECT id, title, done FROM tasks WHERE workspace_id = ?1 ORDER BY id",
    paramsJson: #"["ws1"]"#
)

try client.connectSync(
    options: MobileSyncSessionOptions(
        wsUrl: "wss://sync.example.com/sync/ws",
        clientId: "ios-\(deviceId)",
        token: jwtToken,
        slices: ["workspace:ws1"],
        initialBackoffMs: 100,
        maxBackoffMs: 15_000,
        refreshBeforeExpiryMs: 30_000,
        pingIntervalMs: 25_000,
        pongTimeoutMs: 10_000,
        connectTimeoutMs: 10_000
    )
)
try client.waitSynced(timeoutMs: 10_000)

let subId = try client.subscribeQuery(
    sql: "SELECT id, title FROM tasks WHERE done = 0",
    paramsJson: nil,
    watchedTables: ["tasks"],
    observer: TaskObserver()
)

let handle = try client.subscribeSlice(
    slice: "item:doc-1",
    options: MobileSliceOptions(priority: 1, ttlMs: 300_000)
)
try client.waitForSlice(slice: "item:doc-1", timeoutMs: 10_000)
handle.unsubscribe()

// Apply an edit locally and queue it for sending.
try client.mutate(
    requestId: "req-1",
    slice: "workspace:ws1",
    opsJson: #"[{"op":"upsert","table":"tasks","id":"t1","row":{"workspace_id":"ws1","title":"Edit","done":false}}]"#,
    payloadJson: #"{"type":"createTask","id":"t1","title":"Edit"}"#
)

// Send queued edits from a background thread. `nextMutation` blocks until an edit's slice
// has caught up with the server, and returns nil after `stopSending()`.
Thread.detachNewThread {
    while let json = try? client.nextMutation() {
        let outcome: MobileMutationOutcome = sendToYourAPI(json) // .accepted, .rejected or .retry
        try? client.completeMutation(requestId: requestId(from: json), outcome: outcome)
    }
}

_ = client.unsubscribeQuery(subscriptionId: subId)
try client.disconnectSync()
try client.shutdown()
```

Build from source:

```bash
rustup target add aarch64-apple-ios aarch64-apple-ios-sim
IPHONEOS_DEPLOYMENT_TARGET=16.0 cargo build --release --locked -p warpsync-uniffi --target aarch64-apple-ios
IPHONEOS_DEPLOYMENT_TARGET=16.0 cargo build --release --locked -p warpsync-uniffi --target aarch64-apple-ios-sim

mkdir -p dist/swift-generated dist/headers
cargo run --release --locked -p warpsync-uniffi --bin uniffi-bindgen -- \
  generate --library target/aarch64-apple-ios/release/libwarpsync_uniffi.a \
  --language swift --out-dir dist/swift-generated

cp dist/swift-generated/warpsync_uniffiFFI.h dist/headers/warpsync_uniffiFFI.h
cp dist/swift-generated/warpsync_uniffiFFI.modulemap dist/headers/module.modulemap

xcodebuild -create-xcframework \
  -library target/aarch64-apple-ios/release/libwarpsync_uniffi.a -headers dist/headers \
  -library target/aarch64-apple-ios-sim/release/libwarpsync_uniffi.a -headers dist/headers \
  -output dist/WarpSyncFFI.xcframework
```

## Android (JNI & Kotlin)

1. Unzip `WarpSyncAndroidJniLibs.zip` into `src/main/jniLibs/`.
2. Copy `warpsync_uniffi.kt` to `src/main/java/uniffi/warpsync_uniffi/warpsync_uniffi.kt`.
3. Add JNA in `build.gradle`:

```groovy
dependencies {
  // 5.18.1 ships 16 KB page-aligned libjnidispatch.so for Android 15+.
  implementation 'net.java.dev.jna:jna:5.18.1@aar'
}
```

4. Add R8/ProGuard keep rules (`consumer-rules.pro`):

```proguard
-keep class com.sun.jna.** { *; }
-keep class * implements com.sun.jna.** { *; }
-keep class * extends com.sun.jna.Structure { *; }
-keepclassmembers class * extends com.sun.jna.Structure {
    public <fields>;
    public <init>(...);
}
-dontwarn java.awt.**
-dontwarn javax.swing.**
-dontwarn com.sun.jna.**
-keep class uniffi.warpsync_uniffi.** { *; }
```

```kotlin
import uniffi.warpsync_uniffi.*

val client = WarpSyncMobileClient.openLocal(
    MobileLocalOptions(
        dbPath = File(context.filesDir, "warpsync.sqlite").absolutePath,
        schemaJson = schemaJson,
        sliceTables = mapOf("workspace" to listOf("tasks")),
        readPoolSize = 2u,
    )
)

val rowsJson = client.queryJson(
    sql = "SELECT id, title, done FROM tasks WHERE workspace_id = ?1 ORDER BY id",
    paramsJson = """["ws1"]""",
)

client.connectSync(
    MobileSyncSessionOptions(
        wsUrl = "wss://sync.example.com/sync/ws",
        clientId = "android-$deviceId",
        token = jwtToken,
        slices = listOf("workspace:ws1"),
        initialBackoffMs = 100u,
        maxBackoffMs = 15_000u,
        refreshBeforeExpiryMs = 30_000u,
        pingIntervalMs = 25_000u,
        pongTimeoutMs = 10_000u,
        connectTimeoutMs = 10_000u,
    )
)
client.waitSynced(timeoutMs = 10_000u)

val subId = client.subscribeQuery(
    sql = "SELECT id, title FROM tasks WHERE done = 0",
    paramsJson = null,
    watchedTables = listOf("tasks"),
    observer = object : QueryObserver {
        override fun onRows(rowsJson: String) { /* background thread */ }
    },
)

client.unsubscribeQuery(subId)
client.disconnectSync()
client.shutdown()
```

Build from source (requires Android NDK):

```bash
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android
bash scripts/build-android-jni.sh dist
```

## Expo / React Native

Wrap `WarpSyncMobileClient` in a local Expo module (`expo-modules-core`):

- Fetch pinned release artifacts (verified against `SHA256SUMS.txt`) in `.podspec` (iOS) and a Gradle `preBuild` task (Android).
- Expose client methods as `AsyncFunction`s and forward `TableChangeObserver`, `StatusObserver`, and `ChannelObserver` via `sendEvent` (base64 for binary channel payloads).

## Threading

- Call UniFFI methods off the main thread (`Task.detached` / `Dispatchers.IO`).
- Observer callbacks run on background threads; hop to main before updating UI.
- Interactive transactions (`beginWriteTx`, `beginReadTx`) work identically to Node.
- On sign-out: `disconnectSync()` → `evictSlice(...)` (or delete the DB file) → `shutdown()`.
