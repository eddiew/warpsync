# Mobile (iOS & Android)

`warpsync-uniffi` (UniFFI 0.28) builds the Rust client into native iOS and Android libraries. Both targets bundle SQLite (WAL + FTS5) and run their own Tokio runtime.

## Release Artifacts

Each [GitHub Release](https://github.com/eddiew/warpsync/releases) includes `SHA256SUMS.txt` and:

| Platform | Artifact | Contents | Target |
| --- | --- | --- | --- |
| iOS | `WarpSyncFFI.xcframework.zip` | Static libs (`aarch64-apple-ios`, `aarch64-apple-ios-sim`) + headers | iOS 16.0+ |
| iOS | `warpsync_uniffi.swift` | Swift bindings | Swift 5.9+ |
| Android | `WarpSyncAndroidJniLibs.zip` | `jniLibs/{arm64-v8a,armeabi-v7a,x86_64}/libwarpsync_uniffi.so` | minSdk 24, 16 KB aligned on 64-bit ABIs |
| Android | `warpsync_uniffi.kt` | Kotlin bindings (`package uniffi.warpsync_uniffi`) | JNA `5.18.1@aar` |

## iOS (Swift)

### Setup

- **Xcode:** Unzip `WarpSyncFFI.xcframework.zip`, drag `WarpSyncFFI.xcframework` into **Frameworks, Libraries, and Embedded Content** (**Do Not Embed**), add `warpsync_uniffi.swift`, and link `libc++.tbd`, `Security`, and `SystemConfiguration`.
- **CocoaPods:**

```ruby
Pod::Spec.new do |s|
  s.name                = 'WarpSyncBridge'
  s.version             = '0.3.2'
  s.platforms           = { :ios => '16.0' }
  s.static_framework    = true
  s.libraries           = 'c++'
  s.frameworks          = 'Security', 'SystemConfiguration'
  s.vendored_frameworks = 'Frameworks/WarpSyncFFI.xcframework'
  s.source_files        = 'Generated/warpsync_uniffi.swift', 'WarpSyncBridge.swift'
end
```

### Usage

See [bindings/swift/smoke_test.swift](../bindings/swift/smoke_test.swift) for a full working example.

```swift
import Foundation

final class TaskObserver: QueryObserver {
    func onRows(rowsJson: String) {
        DispatchQueue.main.async {
            print("Tasks:", rowsJson)
        }
    }
}

let schemaJson = """
{
  "tables": [
    {
      "name": "tasks",
      "columns": [
        { "name": "workspace_id", "col_type": "Text", "nullable": false },
        { "name": "title", "col_type": "Text", "nullable": false },
        { "name": "done", "col_type": "Boolean", "nullable": false, "default_sql": "0" }
      ],
      "indexes": [
        { "name": "idx_tasks_ws", "columns": ["workspace_id", "done"], "unique": false }
      ]
    }
  ]
}
"""

// Open SQLite immediately on launch, then attach sync.
let client = try WarpSyncMobileClient.openLocal(
    options: MobileLocalOptions(
        dbPath: dbURL.path,
        schemaJson: schemaJson,
        sliceTables: ["workspace": ["tasks"]],
        readPoolSize: 2
    )
)

let cachedJson = try client.queryJson(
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

let opsJson = """
[{"op":"upsert","table":"tasks","id":"t1","row":{"workspace_id":"ws1","title":"Edit","done":false}}]
"""
try client.mutateOptimistic(requestId: "req-1", slice: "workspace:ws1", opsJson: opsJson)

_ = client.unsubscribeQuery(subscriptionId: subId)
try client.disconnectSync()
try client.shutdown()
```

### Build from Source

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

### Setup

1. Unzip `WarpSyncAndroidJniLibs.zip` into `src/main/jniLibs/` (`arm64-v8a`, `armeabi-v7a`, `x86_64`).
2. Copy `warpsync_uniffi.kt` to `src/main/java/uniffi/warpsync_uniffi/warpsync_uniffi.kt`.
3. Add JNA in `build.gradle`:

```groovy
dependencies {
  // 5.18.1 ships 16 KB page-aligned libjnidispatch.so for Android 15+.
  implementation 'net.java.dev.jna:jna:5.18.1@aar'
}
```

4. Keep JNA and UniFFI classes in `consumer-rules.pro` (or `proguard-rules.pro`):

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

### Usage

```kotlin
import uniffi.warpsync_uniffi.MobileLocalOptions
import uniffi.warpsync_uniffi.MobileSliceOptions
import uniffi.warpsync_uniffi.MobileSyncSessionOptions
import uniffi.warpsync_uniffi.QueryObserver
import uniffi.warpsync_uniffi.WarpSyncMobileClient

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
        override fun onRows(rowsJson: String) {
            // Runs on a background thread.
        }
    },
)

val handle = client.subscribeSlice(
    slice = "item:doc-1",
    options = MobileSliceOptions(priority = 1u, ttlMs = 300_000uL),
)
client.waitForSlice(slice = "item:doc-1", timeoutMs = 10_000uL)
handle.unsubscribe()

client.unsubscribeQuery(subId)
client.disconnectSync()
client.shutdown()
```

### Build from Source

With the Android NDK installed (`ANDROID_NDK_HOME` or `ANDROID_HOME/ndk`):

```bash
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android
bash scripts/build-android-jni.sh dist
```

This builds all three ABIs (API 24 by default; override via `ANDROID_API_LEVEL`), checks 16 KB ELF alignment on 64-bit targets, generates `warpsync_uniffi.kt`, and zips `dist/WarpSyncAndroidJniLibs.zip`.

## Expo / React Native

Wrap `WarpSyncMobileClient` in a local Expo module (`expo-modules-core`):

- **iOS:** Fetch `WarpSyncFFI.xcframework.zip` + `warpsync_uniffi.swift` in the `.podspec` (checked against `SHA256SUMS.txt`).
- **Android:** Fetch `WarpSyncAndroidJniLibs.zip` + `warpsync_uniffi.kt` in a Gradle `preBuild` task, add `net.java.dev.jna:jna:5.18.1@aar`, and include the ProGuard rules above.
- **Bridge:** Expose `openLocal`, `connectSync`, `disconnectSync`, `updateToken`, `queryJson`, `queryRawJson`, `executeLocal`, `mutateOptimistic`, `rejectMutation`, `subscribeSlice`, `evictSlice`, `joinChannel`, `sendChannelBinary`, and `shutdown` as `AsyncFunction`s. Forward `TableChangeObserver`, `StatusObserver`, and `ChannelObserver` via `sendEvent` (base64-encode binary channel payloads across the bridge).

## Threading and Lifecycle

- **Off the UI thread:** UniFFI calls block until the internal Tokio runtime finishes; run them on a background thread (`Task.detached` / `Dispatchers.IO`).
- **Callbacks:** Observer methods fire on background threads; dispatch back to the main thread before updating UI.
- **Transactions:** `beginWriteTx()` (`BEGIN IMMEDIATE`, auto-rolls back on drop) and `beginReadTx()` (`BEGIN DEFERRED`, call `finish()`) work the same as on Node.
- **Sign-out:** Call `disconnectSync()`, evict sensitive slices (`evictSlice`) or delete the SQLite file, then call `shutdown()`.
