'use strict';

const SCHEMA_LOOKUP_CACHE = new WeakMap();

function getTableNodeName(node) {
  if (!node || typeof node !== 'object') return null;
  if (node.kind === 'TableNode') {
    const id = node.table && (node.table.identifier || node.table);
    if (id && typeof id.name === 'string') return id.name;
  }
  return null;
}

function unwrapTableSource(node) {
  if (!node || typeof node !== 'object') return null;
  if (node.kind === 'AliasNode') {
    const tableName = getTableNodeName(node.node);
    const alias = node.alias && typeof node.alias.name === 'string' ? node.alias.name : null;
    if (tableName) return { kind: 'table', tableName, alias: alias || tableName };
    return { kind: 'subquery', subquery: node.node, alias };
  }
  const tableName = getTableNodeName(node);
  if (tableName) return { kind: 'table', tableName, alias: tableName };
  return { kind: 'subquery', subquery: node, alias: null };
}

function extractQueryRoot(compiledOrQuery) {
  if (!compiledOrQuery || typeof compiledOrQuery !== 'object') return null;
  if (typeof compiledOrQuery.compile === 'function') {
    const compiled = compiledOrQuery.compile();
    return compiled && typeof compiled.query === 'object' ? compiled.query : null;
  }
  if (compiledOrQuery.query && typeof compiledOrQuery.query === 'object') {
    return compiledOrQuery.query;
  }
  return compiledOrQuery;
}

function compileInput(compiledOrQuery) {
  if (!compiledOrQuery || typeof compiledOrQuery !== 'object') {
    throw new Error('Expected a Kysely query builder or CompiledQuery object');
  }
  if (typeof compiledOrQuery.compile === 'function') {
    return compiledOrQuery.compile();
  }
  if (typeof compiledOrQuery.sql === 'string') {
    return compiledOrQuery;
  }
  throw new Error('Expected a Kysely query builder (.compile()) or CompiledQuery ({ sql, parameters, query })');
}

function collectSelectTables(node, cteNames, seen, out) {
  if (!node || typeof node !== 'object') return;

  if (Array.isArray(node)) {
    for (let i = 0; i < node.length; i++) {
      collectSelectTables(node[i], cteNames, seen, out);
    }
    return;
  }

  // Skip ReferenceNode (its `.table` holds column qualifiers / aliases, not table sources).
  if (node.kind === 'ReferenceNode') {
    return;
  }

  if (node.kind === 'SelectQueryNode') {
    let localCtes = cteNames;
    if (node.with && Array.isArray(node.with.expressions) && node.with.expressions.length > 0) {
      localCtes = new Set(cteNames);
      const isRecursive = Boolean(node.with.recursive);
      if (isRecursive) {
        // Recursive CTEs may reference themselves inside their own body.
        for (const cte of node.with.expressions) {
          const cteName = cte && cte.name && getTableNodeName(cte.name.table);
          if (cteName) localCtes.add(cteName);
        }
        for (const cte of node.with.expressions) {
          if (cte && cte.expression) {
            collectSelectTables(cte.expression, localCtes, seen, out);
          }
        }
      } else {
        // Non-recursive CTE `i` only sees CTEs `0..i-1`, so `WITH tasks AS (SELECT * FROM tasks)`
        // still records the underlying `tasks` table before shadowing `tasks` for the outer query.
        for (const cte of node.with.expressions) {
          if (cte && cte.expression) {
            collectSelectTables(cte.expression, localCtes, seen, out);
          }
          const cteName = cte && cte.name && getTableNodeName(cte.name.table);
          if (cteName) localCtes.add(cteName);
        }
      }
    }

    if (node.from && Array.isArray(node.from.froms)) {
      for (const fromItem of node.from.froms) {
        const src = unwrapTableSource(fromItem);
        if (!src) continue;
        if (src.kind === 'table') {
          if (!localCtes.has(src.tableName) && !seen.has(src.tableName)) {
            seen.add(src.tableName);
            out.push(src.tableName);
          }
        } else {
          collectSelectTables(src.subquery, localCtes, seen, out);
        }
      }
    }

    if (Array.isArray(node.joins)) {
      for (const join of node.joins) {
        if (join && join.table) {
          const src = unwrapTableSource(join.table);
          if (src && src.kind === 'table') {
            if (!localCtes.has(src.tableName) && !seen.has(src.tableName)) {
              seen.add(src.tableName);
              out.push(src.tableName);
            }
          } else if (src) {
            collectSelectTables(src.subquery, localCtes, seen, out);
          }
        }
        if (join && join.on) {
          collectSelectTables(join.on, localCtes, seen, out);
        }
      }
    }

    if (node.selections) collectSelectTables(node.selections, localCtes, seen, out);
    if (node.where) collectSelectTables(node.where, localCtes, seen, out);
    if (node.having) collectSelectTables(node.having, localCtes, seen, out);
    if (node.setOperations) collectSelectTables(node.setOperations, localCtes, seen, out);
    return;
  }

  for (const key of Object.keys(node)) {
    if (key === 'kind') continue;
    const val = node[key];
    if (val && typeof val === 'object') {
      collectSelectTables(val, cteNames, seen, out);
    }
  }
}

/**
 * Extracts all physical table names referenced by a Kysely query (handling `FROM`, `JOIN`,
 * table aliases, `WITH` CTEs, nested subqueries, and `UNION` set operations).
 */
function extractWatchedTables(compiledOrQuery) {
  const root = extractQueryRoot(compiledOrQuery);
  if (!root) return [];
  const seen = new Set();
  const out = [];
  collectSelectTables(root, new Set(), seen, out);
  return out;
}

function extractSchemaDef(schemaOrSync) {
  if (!schemaOrSync || typeof schemaOrSync !== 'object') return null;
  if (schemaOrSync.schema && Array.isArray(schemaOrSync.schema.tables)) {
    return schemaOrSync.schema;
  }
  if (Array.isArray(schemaOrSync.tables)) {
    return schemaOrSync;
  }
  return null;
}

function resolveDecodeSchema(options) {
  const source = options && (options.sync || options.schema) ? options.sync || options.schema : null;
  if (options && options.decode && !extractSchemaDef(source)) {
    throw new Error('decode: true requires passing `sync` (from defineWarpSync) or `schema` (SchemaDef)');
  }
  return options && options.decode ? source : null;
}

function getSchemaDecodeMap(schemaOrSync) {
  const schemaDef = extractSchemaDef(schemaOrSync);
  if (!schemaDef) return null;
  let cached = SCHEMA_LOOKUP_CACHE.get(schemaDef);
  if (cached !== undefined) return cached;

  const byTable = new Map();
  for (const table of schemaDef.tables) {
    if (!table || !Array.isArray(table.columns)) continue;
    let colMap = null;
    for (const col of table.columns) {
      if (col && (col.col_type === 'Boolean' || col.col_type === 'Json')) {
        if (!colMap) colMap = new Map();
        colMap.set(col.name, col.col_type);
      }
    }
    if (colMap) {
      byTable.set(table.name, colMap);
    }
  }
  cached = byTable.size > 0 ? byTable : null;
  SCHEMA_LOOKUP_CACHE.set(schemaDef, cached);
  return cached;
}

function resolveSelectSources(selectNode, decodeMap, cteCols) {
  const aliasToColMap = new Map();
  const sourceColMaps = [];

  function registerSource(item) {
    const src = unwrapTableSource(item);
    if (!src) return;
    if (src.kind === 'table') {
      // CTEs shadow base tables with the same name.
      const colMap = cteCols.has(src.tableName)
        ? cteCols.get(src.tableName)
        : decodeMap.get(src.tableName) || null;
      aliasToColMap.set(src.alias, colMap);
      if (!aliasToColMap.has(src.tableName)) {
        aliasToColMap.set(src.tableName, colMap);
      }
      if (colMap) sourceColMaps.push(colMap);
    } else if (src.subquery && src.subquery.kind === 'SelectQueryNode') {
      const subCtes = extractCteColumns(src.subquery, decodeMap, cteCols);
      const subCols = collectDecodedColumnsForSelect(src.subquery, decodeMap, subCtes);
      const colMap = subCols.size > 0 ? subCols : null;
      if (src.alias) aliasToColMap.set(src.alias, colMap);
      if (colMap) sourceColMaps.push(colMap);
    }
  }

  if (selectNode.from && Array.isArray(selectNode.from.froms)) {
    for (const item of selectNode.from.froms) {
      registerSource(item);
    }
  }
  if (Array.isArray(selectNode.joins)) {
    for (const join of selectNode.joins) {
      if (join && join.table) registerSource(join.table);
    }
  }
  return { aliasToColMap, sourceColMaps };
}

function extractCteColumns(selectNode, decodeMap, parentCteCols) {
  const cteCols = new Map(parentCteCols);
  if (!selectNode.with || !Array.isArray(selectNode.with.expressions)) return cteCols;
  for (const cte of selectNode.with.expressions) {
    const cteName = cte && cte.name && getTableNodeName(cte.name.table);
    if (!cteName || !cte.expression || cte.expression.kind !== 'SelectQueryNode') continue;
    const cols = collectDecodedColumnsForSelect(cte.expression, decodeMap, cteCols);
    // Record even an empty Map so a CTE shadowing a base table hides unprojected base columns.
    cteCols.set(cteName, cols);
  }
  return cteCols;
}

function collectDecodedColumnsForSelect(selectNode, decodeMap, cteCols) {
  const result = new Map();
  if (!selectNode || selectNode.kind !== 'SelectQueryNode' || !Array.isArray(selectNode.selections)) {
    return result;
  }
  const { aliasToColMap, sourceColMaps } = resolveSelectSources(selectNode, decodeMap, cteCols);

  for (const sel of selectNode.selections) {
    if (!sel || sel.kind !== 'SelectionNode' || !sel.selection) continue;
    const expr = sel.selection;

    if (expr.kind === 'SelectAllNode') {
      for (const colMap of sourceColMaps) {
        for (const [colName, kind] of colMap) {
          result.set(colName, kind);
        }
      }
      continue;
    }

    if (expr.kind === 'ReferenceNode' && expr.column && expr.column.kind === 'SelectAllNode') {
      const qual = getTableNodeName(expr.table);
      const colMap = qual ? aliasToColMap.get(qual) : null;
      if (colMap) {
        for (const [colName, kind] of colMap) {
          result.set(colName, kind);
        }
      }
      continue;
    }

    let ref = expr;
    let outName = null;
    if (expr.kind === 'AliasNode') {
      ref = expr.node;
      outName = expr.alias && typeof expr.alias.name === 'string' ? expr.alias.name : null;
    }
    if (!ref || ref.kind !== 'ReferenceNode' || !ref.column || ref.column.kind !== 'ColumnNode') {
      continue;
    }
    const colName = ref.column.column && typeof ref.column.column.name === 'string' ? ref.column.column.name : null;
    if (!colName) continue;
    const key = outName || colName;

    const qual = getTableNodeName(ref.table);
    if (qual) {
      const colMap = aliasToColMap.get(qual);
      const kind = colMap && colMap.get(colName);
      if (kind) result.set(key, kind);
    } else {
      for (const colMap of sourceColMaps) {
        const kind = colMap.get(colName);
        if (kind) {
          result.set(key, kind);
          break;
        }
      }
    }
  }

  return result;
}

/**
 * Compiles a minimal row decoder for a Kysely query's selected `Boolean` and `Json` columns.
 * Returns `null` when no selected column needs decoding (zero overhead).
 */
function createQueryDecoder(schemaOrSync, compiledOrQuery) {
  const decodeMap = getSchemaDecodeMap(schemaOrSync);
  if (!decodeMap) return null;
  const root = extractQueryRoot(compiledOrQuery);
  if (!root || root.kind !== 'SelectQueryNode') return null;

  const cteCols = extractCteColumns(root, decodeMap, new Map());
  const cols = collectDecodedColumnsForSelect(root, decodeMap, cteCols);
  if (cols.size === 0) return null;

  const entries = Array.from(cols.entries());
  const len = entries.length;

  return function decodeRows(rows) {
    if (!Array.isArray(rows) || rows.length === 0) return rows;
    const out = new Array(rows.length);
    for (let i = 0; i < rows.length; i++) {
      const src = rows[i];
      if (!src || typeof src !== 'object') {
        out[i] = src;
        continue;
      }
      const copy = { ...src };
      for (let j = 0; j < len; j++) {
        const colName = entries[j][0];
        const kind = entries[j][1];
        const v = copy[colName];
        if (v === null || v === undefined) continue;
        if (kind === 'Boolean') {
          copy[colName] = Boolean(v);
        } else if (kind === 'Json' && typeof v === 'string') {
          copy[colName] = JSON.parse(v);
        }
      }
      out[i] = copy;
    }
    return out;
  };
}

function normalizeParams(parameters) {
  if (!parameters || parameters.length === 0) return [];
  return Array.isArray(parameters) ? parameters : Array.from(parameters);
}

function applyOptionalDecode(rows, compiled, decodeSchema) {
  if (!decodeSchema) return rows;
  const decoder = createQueryDecoder(decodeSchema, compiled);
  return decoder ? decoder(rows) : rows;
}

function querySync(client, qb, options = {}) {
  const decodeSchema = resolveDecodeSchema(options);
  const compiled = compileInput(qb);
  const rows = client.querySync(compiled.sql, normalizeParams(compiled.parameters));
  return applyOptionalDecode(rows, compiled, decodeSchema);
}

async function query(client, qb, options = {}) {
  const decodeSchema = resolveDecodeSchema(options);
  const compiled = compileInput(qb);
  const rows = await client.query(compiled.sql, normalizeParams(compiled.parameters));
  return applyOptionalDecode(rows, compiled, decodeSchema);
}

async function queryAsync(client, qb, options = {}) {
  const decodeSchema = resolveDecodeSchema(options);
  const compiled = compileInput(qb);
  const params = normalizeParams(compiled.parameters);
  const rows =
    typeof client.queryAsync === 'function'
      ? await client.queryAsync(compiled.sql, params)
      : await client.query(compiled.sql, params);
  return applyOptionalDecode(rows, compiled, decodeSchema);
}

function subscribe(client, qb, onRows, options = {}) {
  if (typeof onRows !== 'function') {
    throw new Error('subscribe(client, query, onRows, options?) requires an onRows callback');
  }
  const decodeSchema = resolveDecodeSchema(options);
  const compiled = compileInput(qb);
  const watchedTables =
    options.watchedTables !== undefined ? options.watchedTables : extractWatchedTables(compiled);
  const decoder = decodeSchema ? createQueryDecoder(decodeSchema, compiled) : null;

  const callback = decoder ? (rows) => onRows(decoder(rows)) : onRows;
  return client.subscribeQuery(
    compiled.sql,
    normalizeParams(compiled.parameters),
    callback,
    watchedTables,
  );
}

function createQueryClient(client, options = {}) {
  if (!client || typeof client.querySync !== 'function') {
    throw new Error('createQueryClient(client, options?) requires a WarpSyncClient instance');
  }
  const baseOpts = {
    sync: options.sync,
    schema: options.schema,
    decode: Boolean(options.decode),
  };
  resolveDecodeSchema(baseOpts);

  return Object.freeze({
    querySync(qb) {
      return querySync(client, qb, baseOpts);
    },
    query(qb) {
      return query(client, qb, baseOpts);
    },
    queryAsync(qb) {
      return queryAsync(client, qb, baseOpts);
    },
    subscribe(qb, onRows, subOpts) {
      return subscribe(client, qb, onRows, subOpts ? { ...baseOpts, ...subOpts } : baseOpts);
    },
  });
}

function createWarpSyncDialect(client, options) {
  if (!client || typeof client.query !== 'function') {
    throw new Error('createWarpSyncDialect(client, options) requires a WarpSyncClient instance');
  }
  if (
    !options ||
    !options.kysely ||
    typeof options.kysely.SqliteAdapter !== 'function' ||
    typeof options.kysely.SqliteIntrospector !== 'function' ||
    typeof options.kysely.SqliteQueryCompiler !== 'function'
  ) {
    throw new Error(
      'createWarpSyncDialect requires options.kysely = { SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler }',
    );
  }
  const { SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler } = options.kysely;
  const decodeSchema = resolveDecodeSchema(options);

  class WarpSyncConnection {
    constructor() {
      /** @type {{ state: 'idle' } | { state: 'in_tx', tx: any }} */
      this._txState = { state: 'idle' };
    }

    async executeQuery(compiledQuery) {
      const params = normalizeParams(compiledQuery.parameters);
      const queryNode = compiledQuery.query;
      const kind = queryNode && queryNode.kind;
      const isSelect =
        kind && kind !== 'RawNode'
          ? kind === 'SelectQueryNode'
          : /^\s*(select|with|pragma|explain)\b/i.test(compiledQuery.sql);

      if (isSelect) {
        const rows =
          this._txState.state === 'in_tx'
            ? await this._txState.tx.query(compiledQuery.sql, params)
            : await client.query(compiledQuery.sql, params);
        return { rows: applyOptionalDecode(rows, compiledQuery, decodeSchema) };
      }

      if (queryNode && queryNode.returning) {
        throw new Error(
          'WarpSync executeLocal() does not support RETURNING clauses; run a follow-up SELECT inside the transaction',
        );
      }

      if (this._txState.state === 'idle' && typeof client.executeLocal !== 'function') {
        throw new Error('WarpSyncClient does not expose executeLocal() for local writes');
      }

      const res =
        this._txState.state === 'in_tx'
          ? await this._txState.tx.executeLocal(compiledQuery.sql, params)
          : await client.executeLocal(compiledQuery.sql, params);
      return {
        numAffectedRows: BigInt(res && typeof res.rowsAffected === 'number' ? res.rowsAffected : 0),
        rows: [],
      };
    }

    async *streamQuery(compiledQuery) {
      const res = await this.executeQuery(compiledQuery);
      yield res;
    }
  }

  class WarpSyncDriver {
    async init() {}
    async acquireConnection() {
      return new WarpSyncConnection();
    }
    async beginTransaction(connection) {
      if (connection._txState.state !== 'idle') {
        throw new Error('Transaction already active on this WarpSyncConnection');
      }
      if (typeof client.beginWriteTx !== 'function') {
        throw new Error('WarpSyncClient does not expose beginWriteTx()');
      }
      const tx = await client.beginWriteTx();
      connection._txState = { state: 'in_tx', tx };
    }
    async commitTransaction(connection) {
      if (connection._txState.state !== 'in_tx') {
        throw new Error('Cannot commit: no active transaction on this WarpSyncConnection');
      }
      const tx = connection._txState.tx;
      connection._txState = { state: 'idle' };
      await tx.commit();
    }
    async rollbackTransaction(connection) {
      if (connection._txState.state !== 'in_tx') {
        throw new Error('Cannot rollback: no active transaction on this WarpSyncConnection');
      }
      const tx = connection._txState.tx;
      connection._txState = { state: 'idle' };
      await tx.rollback();
    }
    async releaseConnection(connection) {
      if (connection && connection._txState.state === 'in_tx') {
        const tx = connection._txState.tx;
        connection._txState = { state: 'idle' };
        try {
          await tx.rollback();
        } catch {
          // best-effort cleanup of abandoned transaction
        }
      }
    }
    async destroy() {}
  }

  return {
    createAdapter: () => new SqliteAdapter(),
    createDriver: () => new WarpSyncDriver(),
    createIntrospector: (db) => new SqliteIntrospector(db),
    createQueryCompiler: () => new SqliteQueryCompiler(),
  };
}

module.exports = {
  extractWatchedTables,
  createQueryDecoder,
  querySync,
  query,
  queryAsync,
  subscribe,
  createQueryClient,
  createWarpSyncDialect,
};
