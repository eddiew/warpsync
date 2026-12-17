# Mobile Integration (iOS & Android)

WarpSync compiles its Rust client core (`warpsync-client` + `warpsync-sqlite`) into native mobile libraries via `warpsync-uniffi` (UniFFI 0.28). Both platforms bundle SQLite with WAL and FTS5 enabled and run an internal multi-threaded Tokio runtime, so mobile apps do not need to embed a separate SQLite driver or manage Rust async runtimes.

## Release Artifacts

Every [GitHub Release](https://github.com/eddiew/warpsync/releases) ships prebuilt mobile binaries alongside `SHA256SUMS.txt`:

| Platform | Artifact | Contents | Requirements |
| --- | --- | --- | --- |
| iOS | `WarpSyncFFI.xcframework.zip` | Static libraries for `aarch64-apple-ios` and `aarch64-apple-ios-sim` + C headers / modulemap | iOS 16.0+ |
| iOS | `warpsync_uniffi.swift` | Generated Swift UniFFI bindings | Swift 5.9+ |
| Android | `WarpSyncAndroidJniLibs.zip` | `jniLibs/{arm64-v8a,armeabi-v7a,x86_64}/libwarpsync_uniffi.so` | minSdk 24, 16 KB ELF page-aligned on 64-bit ABIs (Android 15+) |
| Android | `warpsync_uniffi.kt` | Generated Kotlin UniFFI bindings (`package uniffi.warpsync_uniffi`) | JNA `5.18.1@aar` |

---

## iOS Integration (Swift & XCFramework)

### 1. Add the Framework and Swift Bindings

**Xcode project:**

1. Download and unzip `WarpSyncFFI.xcframework.zip` and `warpsync_uniffi.swift` from the release.
2. Drag `WarpSyncFFI.xcframework` into **Frameworks, Libraries, and Embedded Content** (set to **Do Not Embed**, because it contains static libraries).
3. Add `warpsync_uniffi.swift` to your app or framework target.
4. Link `libc++.tbd`, `Security.framework`, and `SystemConfiguration.framework`.

**CocoaPods (`.podspec`):**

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

### 2. Swift Usage

See [bindings/swift/smoke_test.swift](../bindings/swift/smoke_test.swift) for a complete, CI-tested Swift program exercising every API.

```swift
import Foundation

final class TaskObserver: QueryObserver {
    func onRows(rowsJson: String) {
        // Fires on a background thread; dispatch UI updates to MainActor.
        DispatchQueue.main.async {
            print("Updated tasks:", rowsJson)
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

// 1. Open local SQLite immediately on launch (offline-first).
let client = try WarpSyncMobileClient.openLocal(
    options: MobileLocalOptions(
        dbPath: dbURL.path,
        schemaJson: schemaJson,
        sliceTables: ["workspace": ["tasks"]],
        readPoolSize: 2
    )
)

// 2. Query cached rows immediately before network finishes.
let cachedJson = try client.queryJson(
    sql: "SELECT id, title, done FROM tasks WHERE workspace_id = ?1 ORDER BY id",
    paramsJson: #"["ws1"]"#
)

// 3. Attach live WebSocket sync once authenticated.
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

// 4. Observe reactive queries, dirty tables, or sync status.
let querySubId = try client.subscribeQuery(
    sql: "SELECT id, title FROM tasks WHERE done = 0",
    paramsJson: nil,
    watchedTables: ["tasks"],
    observer: TaskObserver()
)

// 5. Dynamic ref-counted slice subscription with priority and optional TTL.
let handle = try client.subscribeSlice(
    slice: "item:doc-1",
    options: MobileSliceOptions(priority: 1, ttlMs: 300_000)
)
try client.waitForSlice(slice: "item:doc-1", timeoutMs: 10_000)
handle.unsubscribe() // Keeps rows warm until ttlMs expires; or use handle.unsubscribeAndEvict().

// 6. Optimistic write and rollback.
let opsJson = """
[{"op":"upsert","table":"tasks","id":"t1","row":{"workspace_id":"ws1","title":"Mobile edit","done":false}}]
"""
try client.mutateOptimistic(requestId: "req-1", slice: "workspace:ws1", opsJson: opsJson)

// Clean up on sign-out:
_ = client.unsubscribeQuery(subscriptionId: querySubId)
try client.disconnectSync()
try client.shutdown()
```

### 3. Build the XCFramework from Source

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

---

## Android Integration (JNI & Kotlin)

### 1. Add JNI Libraries, Kotlin Bindings, and JNA

1. Download `WarpSyncAndroidJniLibs.zip` and `warpsync_uniffi.kt` from the release.
2. Unzip `WarpSyncAndroidJniLibs.zip` so the `.so` files land at:
   - `src/main/jniLibs/arm64-v8a/libwarpsync_uniffi.so`
   - `src/main/jniLibs/armeabi-v7a/libwarpsync_uniffi.so`
   - `src/main/jniLibs/x86_64/libwarpsync_uniffi.so`
3. Place `warpsync_uniffi.kt` at `src/main/java/uniffi/warpsync_uniffi/warpsync_uniffi.kt`.
4. Add JNA in `build.gradle`:

```groovy
dependencies {
  // JNA 5.18.1 bundles 16 KB page-aligned libjnidispatch.so for Android 15+ devices,
  // matching WarpSync's 16 KB ELF alignment on arm64-v8a and x86_64.
  implementation 'net.java.dev.jna:jna:5.18.1@aar'
}
```

5. Keep JNA and UniFFI classes in `consumer-rules.pro` (or `proguard-rules.pro`) for release builds with R8/ProGuard enabled:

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

### 2. Kotlin Usage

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

// Query cached SQLite rows immediately (call on Dispatchers.IO):
val rowsJson = client.queryJson(
    sql = "SELECT id, title, done FROM tasks WHERE workspace_id = ?1 ORDER BY id",
    paramsJson = """["ws1"]""",
)

// Attach live sync once authenticated:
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
            // Fires on a background thread.
        }
    },
)

val sliceHandle = client.subscribeSlice(
    slice = "item:doc-1",
    options = MobileSliceOptions(priority = 1u, ttlMs = 300_000uL),
)
client.waitForSlice(slice = "item:doc-1", timeoutMs = 10_000uL)
sliceHandle.unsubscribe()

// Clean up on sign-out:
client.unsubscribeQuery(subId)
client.disconnectSync()
client.shutdown()
```

### 3. Build Android JNI Libraries from Source

Install the Android NDK (set `ANDROID_NDK_HOME` or install under `ANDROID_HOME/ndk`) and Rust targets, then run the repo script:

```bash
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android
bash scripts/build-android-jni.sh dist
```

The script compiles `libwarpsync_uniffi.so` for all three ABIs (API level 24 by default; override via `ANDROID_API_LEVEL`), links 64-bit targets with `-Wl,-z,max-page-size=16384`, verifies every `PT_LOAD` segment has 16 KB alignment via `llvm-readelf`, generates `warpsync_uniffi.kt`, and packs `dist/WarpSyncAndroidJniLibs.zip`.

---

## Expo / React Native Native Module Pattern

To share one JS/TypeScript client layer across iOS and Android in an Expo app, wrap `WarpSyncMobileClient` in a local Expo module (`expo-modules-core`):

1. **Fetch pinned release assets at build time:**
   - **iOS (`.podspec`):** Run a small fetch script (verifying `SHA256SUMS.txt`) to place `WarpSyncFFI.xcframework` under `ios/Frameworks/` and `warpsync_uniffi.swift` under `ios/Generated/`, then reference both in `s.vendored_frameworks` and `s.source_files`.
   - **Android (`build.gradle`):** Register a Gradle task before `preBuild` that downloads and unzips `WarpSyncAndroidJniLibs.zip` into `android/src/main/jniLibs/` and `warpsync_uniffi.kt` into `android/src/main/java/uniffi/warpsync_uniffi/`. Include `implementation 'net.java.dev.jna:jna:5.18.1@aar'` and `consumerProguardFiles 'consumer-rules.pro'`.
2. **Expose a thin JSON bridge:**
   - Expose `openLocal`, `connectSync`, `disconnectSync`, `updateToken`, `queryJson`, `queryRawJson`, `executeLocal`, `executeLocalBatch`, `mutateOptimistic`, `rejectMutation`, `subscribeSlice`, `evictSlice`, `joinChannel`, `sendChannelBinary`, and `shutdown` as async functions (`AsyncFunction`).
   - Forward `TableChangeObserver`, `StatusObserver`, and `ChannelObserver` callbacks to JS via Expo module events (`sendEvent`). For binary channel payloads (such as `@warpsync/yjs`), base64-encode `Vec<u8>` / `Data` / `ByteArray` across the RN bridge.
3. **Open local SQLite first:** Call `openLocal` on app startup so screens read cached SQLite rows immediately, then call `connectSync` once your session token is ready.

---

## Threading and Lifecycle Notes

- **Keep UI threads unblocked:** UniFFI methods on `WarpSyncMobileClient` block until the internal Tokio runtime completes them. Run them off the main thread (Swift `Task.detached` / dedicated actor; Kotlin `withContext(Dispatchers.IO)`).
- **Observer callbacks fire on background threads:** Always hop back to the main thread (`Dispatchers.Main` / `DispatchQueue.main` / `MainActor`) before touching UI state.
- **Interactive transactions:** `beginWriteTx()` (`BEGIN IMMEDIATE`) and `beginReadTx()` (`BEGIN DEFERRED`) are exposed on mobile too (`MobileWriteTx`, `MobileReadTx`). Dropping `MobileWriteTx` without calling `commit()` rolls back cleanly; call `finish()` on `MobileReadTx` to return the connection to the WAL read pool.
- **Token refresh and backgrounding:** Call `updateToken(token, slices)` before your JWT expires (`refreshBeforeExpiryMs` defaults to 30 seconds). When signing out, call `disconnectSync()`, evict sensitive slices (`evictSlice`) or remove the SQLite file, and call `shutdown()`.
