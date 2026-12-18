import cjs from './kysely.cjs';

export const {
  extractWatchedTables,
  createQueryDecoder,
  querySync,
  query,
  queryAsync,
  subscribe,
  createQueryClient,
  createWarpSyncDialect,
} = cjs;

export default cjs;
