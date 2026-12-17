#!/usr/bin/env bash
set -euo pipefail

# Cross-compiles `warpsync-uniffi` for Android (arm64-v8a, armeabi-v7a, x86_64),
# generates Kotlin UniFFI bindings, verifies 16 KB ELF page alignment for 64-bit
# ABIs (Android 15+ requirement), and packages `WarpSyncAndroidJniLibs.zip`.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${1:-$REPO_ROOT/dist}"
API_LEVEL="${ANDROID_API_LEVEL:-24}"
TARGET_DIR="${CARGO_TARGET_DIR:-$REPO_ROOT/target}"

resolve_ndk() {
  for candidate in "${ANDROID_NDK_LATEST_HOME:-}" "${ANDROID_NDK_HOME:-}" "${ANDROID_NDK_ROOT:-}" "${ANDROID_NDK:-}"; do
    if [[ -n "$candidate" && -d "$candidate/toolchains/llvm/prebuilt" ]]; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  for sdk_root in "${ANDROID_HOME:-}" "${ANDROID_SDK_ROOT:-}" "$HOME/Library/Android/sdk" "$HOME/Android/Sdk"; do
    if [[ -n "$sdk_root" && -d "$sdk_root/ndk" ]]; then
      local latest
      latest="$(ls -1 "$sdk_root/ndk" | sort -V | tail -n 1)"
      if [[ -n "$latest" && -d "$sdk_root/ndk/$latest/toolchains/llvm/prebuilt" ]]; then
        printf '%s\n' "$sdk_root/ndk/$latest"
        return 0
      fi
    fi
  done
  echo "Android NDK not found. Set ANDROID_NDK_HOME or install an NDK under ANDROID_HOME/ndk." >&2
  exit 1
}

NDK_DIR="$(resolve_ndk)"
PREBUILT_DIR="$(find "$NDK_DIR/toolchains/llvm/prebuilt" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
if [[ -z "$PREBUILT_DIR" || ! -d "$PREBUILT_DIR/bin" ]]; then
  echo "Could not locate NDK LLVM prebuilt bin directory under $NDK_DIR" >&2
  exit 1
fi
BIN="$PREBUILT_DIR/bin"
echo "[android] Using NDK: $NDK_DIR ($PREBUILT_DIR), API level: $API_LEVEL"

export AR_aarch64_linux_android="$BIN/llvm-ar"
export CC_aarch64_linux_android="$BIN/aarch64-linux-android${API_LEVEL}-clang"
export CXX_aarch64_linux_android="$BIN/aarch64-linux-android${API_LEVEL}-clang++"
export RANLIB_aarch64_linux_android="$BIN/llvm-ranlib"
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$CC_aarch64_linux_android"
export CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS="-C link-arg=-Wl,-z,max-page-size=16384"

export AR_armv7_linux_androideabi="$BIN/llvm-ar"
export CC_armv7_linux_androideabi="$BIN/armv7a-linux-androideabi${API_LEVEL}-clang"
export CXX_armv7_linux_androideabi="$BIN/armv7a-linux-androideabi${API_LEVEL}-clang++"
export RANLIB_armv7_linux_androideabi="$BIN/llvm-ranlib"
export CARGO_TARGET_ARMV7_LINUX_ANDROIDEABI_LINKER="$CC_armv7_linux_androideabi"

export AR_x86_64_linux_android="$BIN/llvm-ar"
export CC_x86_64_linux_android="$BIN/x86_64-linux-android${API_LEVEL}-clang"
export CXX_x86_64_linux_android="$BIN/x86_64-linux-android${API_LEVEL}-clang++"
export RANLIB_x86_64_linux_android="$BIN/llvm-ranlib"
export CARGO_TARGET_X86_64_LINUX_ANDROID_LINKER="$CC_x86_64_linux_android"
export CARGO_TARGET_X86_64_LINUX_ANDROID_RUSTFLAGS="-C link-arg=-Wl,-z,max-page-size=16384"

cd "$REPO_ROOT"

TARGETS=(
  "aarch64-linux-android:arm64-v8a:16384"
  "armv7-linux-androideabi:armeabi-v7a:0"
  "x86_64-linux-android:x86_64:16384"
)

rm -rf "$OUT_DIR/jniLibs" "$OUT_DIR/kotlin-generated" "$OUT_DIR/WarpSyncAndroidJniLibs.zip" "$OUT_DIR/warpsync_uniffi.kt"
mkdir -p "$OUT_DIR/jniLibs" "$OUT_DIR/kotlin-generated"

for entry in "${TARGETS[@]}"; do
  IFS=':' read -r triple abi min_align <<< "$entry"
  echo "[android] Building warpsync-uniffi for $triple ($abi)..."
  cargo build --release --locked -p warpsync-uniffi --target "$triple"

  src_so="$TARGET_DIR/$triple/release/libwarpsync_uniffi.so"
  dst_dir="$OUT_DIR/jniLibs/$abi"
  dst_so="$dst_dir/libwarpsync_uniffi.so"
  mkdir -p "$dst_dir"
  cp "$src_so" "$dst_so"
  "$BIN/llvm-strip" --strip-unneeded "$dst_so"

  if [[ "$min_align" != "0" ]]; then
    # Verify every PT_LOAD segment has alignment >= 16384 (0x4000).
    alignments="$("$BIN/llvm-readelf" -l "$dst_so" | awk '/LOAD/{print $NF}')"
    while IFS= read -r align_hex; do
      [[ -z "$align_hex" ]] && continue
      align_dec=$((align_hex))
      if (( align_dec < min_align )); then
        echo "[android] ERROR: $dst_so PT_LOAD alignment $align_hex ($align_dec) < $min_align" >&2
        exit 1
      fi
    done <<< "$alignments"
    echo "[android] Verified 16 KB ELF alignment for $abi"
  fi
done

echo "[android] Generating Kotlin UniFFI bindings..."
cargo run --release --locked -p warpsync-uniffi --bin uniffi-bindgen -- \
  generate \
  --library "$TARGET_DIR/aarch64-linux-android/release/libwarpsync_uniffi.so" \
  --language kotlin \
  --out-dir "$OUT_DIR/kotlin-generated"

cp "$OUT_DIR/kotlin-generated/uniffi/warpsync_uniffi/warpsync_uniffi.kt" "$OUT_DIR/warpsync_uniffi.kt"

(cd "$OUT_DIR" && zip -r -y WarpSyncAndroidJniLibs.zip jniLibs)
ls -lh "$OUT_DIR/jniLibs/"*/libwarpsync_uniffi.so "$OUT_DIR/WarpSyncAndroidJniLibs.zip" "$OUT_DIR/warpsync_uniffi.kt"
