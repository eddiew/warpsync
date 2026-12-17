'use strict';

const fs = require('node:fs');
const path = require('node:path');

function platformLibName() {
  switch (process.platform) {
    case 'darwin':
      return 'libwarpsync_napi.dylib';
    case 'win32':
      return 'warpsync_napi.dll';
    default:
      return 'libwarpsync_napi.so';
  }
}

function loadAddonFromPath(addonPath) {
  const resolved = path.resolve(addonPath);
  const mod = { exports: {} };
  process.dlopen(mod, resolved);
  return mod.exports;
}

function loadNativeBinding() {
  if (process.env.WARPSYNC_NAPI_PATH) {
    const explicit = path.resolve(process.env.WARPSYNC_NAPI_PATH);
    if (!fs.existsSync(explicit)) {
      throw new Error(
        `WARPSYNC_NAPI_PATH points to a missing file: ${explicit}`,
      );
    }
    return loadAddonFromPath(explicit);
  }

  const libName = platformLibName();
  const prebuildName = `warpsync-node-${process.platform}-${process.arch}.node`;
  const candidates = [
    path.join(__dirname, 'prebuilds', prebuildName),
    path.join(__dirname, 'warpsync_napi.node'),
    path.join(__dirname, 'warpsync.node'),
  ];

  if (process.env.CARGO_TARGET_DIR) {
    candidates.push(
      path.join(process.env.CARGO_TARGET_DIR, 'release', libName),
      path.join(process.env.CARGO_TARGET_DIR, 'debug', libName),
    );
  }

  candidates.push(
    path.resolve(__dirname, '../../target/release', libName),
    path.resolve(__dirname, '../../target/debug', libName),
  );

  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) {
      return loadAddonFromPath(candidate);
    }
  }

  throw new Error(
    `Could not locate native warpsync-napi addon. Searched:\n  - ${candidates.join(
      '\n  - ',
    )}\nBuild it with: cargo build -p warpsync-napi (or set WARPSYNC_NAPI_PATH).`,
  );
}

module.exports = loadNativeBinding();
