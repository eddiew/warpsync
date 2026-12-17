# `@warpsync/yjs`

Lightweight Yjs document provider multiplexed over WarpSync's existing authenticated WebSocket binary channels, with optional local SQLite snapshot caching.

## Usage

```js
import * as Y from 'yjs';
import { WarpSyncClient } from '@warpsync/node';
import { SqliteYjsCache, WarpSyncYjsProvider } from '@warpsync/yjs';

const cache = new SqliteYjsCache(client);
const doc = new Y.Doc();

const provider = new WarpSyncYjsProvider({
  client,
  channel: 'doc:123',
  document: doc,
  yjs: Y,
  cache,
});

provider.on('cached', () => console.log('Rendered immediately from local SQLite'));
provider.on('synced', () => console.log('Synced with warpsync-yjs'));
provider.on('staleGeneration', () => {
  // Server document was recreated; destroy and reopen with a fresh Y.Doc
});
```
