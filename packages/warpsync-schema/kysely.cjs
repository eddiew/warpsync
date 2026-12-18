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
    if (tableName) return { tableName, alias: alias || tableName };
    return { subquery: node.node, alias };
  }
  const tableName = getTableNodeName(node);
  if (tableName) return { tableName, alias: tableName };
  return { subquery: node, alias: null };
}

function collectSelectTables(node, cteNames, seen, out) {
  if (!node || typeof node !== 'object') return;

  if (Array.isArray(node)) {
    for (let i = 0; i < node.length; i++) {
      collectSelectTables(node[i], cteNames, seen, out);
    }
    return;
  }

  // Skip ReferenceNode.table (which holds column qualifiers / aliases, not table sources).
  if (node.kind === 'ReferenceNode') {
    return;
  }

  if (node.kind === 'SelectQueryNode') {
    let localCtes = cteNames;
    if (node.with && Array.isArray(node.with.expressions) && node.with.expressions.length > 0) {
      localCtes = new Set(cteNames);
      for (const cte of node.with.expressions) {
        const cteName = cte && cte.name && getTableNodeName(cte.name.table);
        if (cteName) localCtes.add(cteName);
      }
      for (const cte of node.with.expressions) {
        if (cte && cte.expression) {
          collectSelectTables(cte.expression, localCtes, seen, out);
        }
      }
    }

    if (node.from && Array.isArray(node.from.froms)) {
      for (const fromItem of node.from.froms) {
        const src = unwrapTableSource(fromItem);
        if (!src) continue;
        if (src.tableName) {
          if (!localCtes.has(src.tableName) && !seen.has(src.tableName)) {
            seen.add(src.tableName);
            out.push(src.tableName);
          }
        } else if (src.subquery) {
          collectSelectTables(src.subquery, localCtes, seen, out);
        }
      }
    }

    if (Array.isArray(node.joins)) {
      for (const join of node.joins) {
        if (join && join.table) {
          const src = unwrapTableSource(join.table);
          if (src && src.tableName) {
            if (!localCtes.has(src.tableName) && !seen.has(src.tableName)) {
              seen.add(src.tableName);
              out.push(src.tableName);
            }
          } else if (src && src.subquery) {
            collectSelectTables(src.subquery, localCtes, seen, out);
          }
        }
        if (join && join.on) {
          collectSelectTables(join.on, localCtes, seen, out);
        }
      }
    }

    // Recurse into selections, where, having, setOperations for any nested subqueries.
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

/**
 * Extracts all physical table names referenced by a Kysely query (handling `FROM`, `JOIN`,
 * table aliases, `WITH` CTEs, nested subqueries, and `UNION` set operations).
 */
function extractWatchedTables(compiledOrQuery) {
  const root =
    compiledOrQuery && typeof compiledOrQuery.compile === 'function'
      ? compiledOrQuery.compile().query
      : compiledOrQuery && compiledOrQuery.query
        ? compiledOrQuery.query
        : compiledOrQuery;
  if (!root || typeof root !== 'object') return [];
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

function resolveSelectSources(selectNode) {
  const aliasToTable = new Map();
  const tables = [];

  if (selectNode.from && Array.isArray(selectNode.from.froms)) {
    for (const item of selectNode.from.froms) {
      const src = unwrapTableSource(item);
      if (src && src.tableName) {
        aliasToTable.set(src.alias, src.tableName);
        aliasToTable.set(src.tableName, src.tableName);
        tables.push(src.tableName);
      }
    }
  }
  if (Array.isArray(selectNode.joins)) {
    for (const join of selectNode.joins) {
      if (join && join.table) {
        const src = unwrapTableSource(join.table);
        if (src && src.tableName) {
          aliasToTable.set(src.alias, src.tableName);
          aliasToTable.set(src.tableName, src.tableName);
          tables.push(src.tableName);
        }
      }
    }
  }
  return { aliasToTable, tables };
}

function extractCteColumns(selectNode, decodeMap) {
  const cteCols = new Map();
  if (!selectNode.with || !Array.isArray(selectNode.with.expressions)) return cteCols;
  for (const cte of selectNode.with.expressions) {
    const cteName = cte && cte.name && getTableNodeName(cte.name.table);
    if (!cteName || !cte.expression || cte.expression.kind !== 'SelectQueryNode') continue;
    const cols = collectDecodedColumnsForSelect(cte.expression, decodeMap, cteCols);
    if (cols.size > 0) {
      cteCols.set(cteName, cols);
    }
  }
  return cteCols;
}

function collectDecodedColumnsForSelect(selectNode, decodeMap, cteCols) {
  const result = new Map();
  if (!selectNode || selectNode.kind !== 'SelectQueryNode' || !Array.isArray(selectNode.selections)) {
    return result;
  }
  const { aliasToTable, tables } = resolveSelectSources(selectNode);

  function lookupTableColMap(tableOrAlias) {
    const resolved = aliasToTable.get(tableOrAlias) || tableOrAlias;
    return decodeMap.get(resolved) || cteCols.get(resolved) || null;
  }

  for (const sel of selectNode.selections) {
    if (!sel || sel.kind !== 'SelectionNode' || !sel.selection) continue;
    const expr = sel.selection;

    if (expr.kind === 'SelectAllNode') {
      for (const tbl of tables) {
        const colMap = lookupTableColMap(tbl);
        if (colMap) {
          for (const [colName, kind] of colMap) {
            result.set(colName, kind);
          }
        }
      }
      continue;
    }

    if (expr.kind === 'ReferenceNode' && expr.column && expr.column.kind === 'SelectAllNode') {
      const qual = getTableNodeName(expr.table);
      if (qual) {
        const colMap = lookupTableColMap(qual);
        if (colMap) {
          for (const [colName, kind] of colMap) {
            result.set(colName, kind);
          }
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
      const colMap = lookupTableColMap(qual);
      const kind = colMap && colMap.get(colName);
      if (kind) result.set(key, kind);
    } else {
      for (const tbl of tables) {
        const colMap = lookupTableColMap(tbl);
        const kind = colMap && colMap.get(colName);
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
  const root =
    compiledOrQuery && typeof compiledOrQuery.compile === 'function'
      ? compiledOrQuery.compile().query
      : compiledOrQuery && compiledOrQuery.query
        ? compiledOrQuery.query
        : compiledOrQuery;
  if (!root || root.kind !== 'SelectQueryNode') return null;

  const cteCols = extractCteColumns(root, decodeMap);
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

function querySync(client, qb, options = {}) {
  const compiled = compileInput(qb);
  const rows = client.querySync(compiled.sql, normalizeParams(compiled.parameters));
  if (options.decode && (options.sync || options.schema)) {
    const decoder = createQueryDecoder(options.sync || options.schema, compiled);
    if (decoder) return decoder(rows);
  }
  return rows;
}

async function query(client, qb, options = {}) {
  const compiled = compileInput(qb);
  const rows = await client.query(compiled.sql, normalizeParams(compiled.parameters));
  if (options.decode && (options.sync || options.schema)) {
    const decoder = createQueryDecoder(options.sync || options.schema, compiled);
    if (decoder) return decoder(rows);
  }
  return rows;
}

async function queryAsync(client, qb, options = {}) {
  const compiled = compileInput(qb);
  const rows = await client.queryAsync(compiled.sql, normalizeParams(compiled.parameters));
  if (options.decode && (options.sync || options.schema)) {
    const decoder = createQueryDecoder(options.sync || options.schema, compiled);
    if (decoder) return decoder(rows);
  }
  return rows;
}

function subscribe(client, qb, onRows, options = {}) {
  if (typeof onRows !== 'function') {
    throw new Error('subscribe(client, query, onRows, options?) requires an onRows callback');
  }
  const compiled = compileInput(qb);
  const watchedTables =
    options.watchedTables !== undefined ? options.watchedTables : extractWatchedTables(compiled);
  const decoder =
    options.decode && (options.sync || options.schema)
      ? createQueryDecoder(options.sync || options.schema, compiled)
      : null;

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
  const schemaSource = options.sync || options.schema || null;
  const decode = Boolean(options.decode && schemaSource);

  class WarpSyncConnection {
    constructor() {
      this._tx = null;
    }

    async executeQuery(compiledQuery) {
      const params = normalizeParams(compiledQuery.parameters);
      const kind = compiledQuery.query && compiledQuery.query.kind;
      const isSelect =
        kind && kind !== 'RawNode'
          ? kind === 'SelectQueryNode'
          : /^\s*(select|with|pragma|explain)\b/i.test(compiledQuery.sql);

      if (isSelect) {
        let rows = this._tx
          ? await this._tx.query(compiledQuery.sql, params)
          : await client.query(compiledQuery.sql, params);
        if (decode) {
          const decoder = createQueryDecoder(schemaSource, compiledQuery);
          if (decoder) rows = decoder(rows);
        }
        return { rows };
      }

      const res = this._tx
        ? await this._tx.executeLocal(compiledQuery.sql, params)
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
      if (typeof client.beginWriteTx !== 'function') {
        throw new Error('WarpSyncClient does not expose beginWriteTx()');
      }
      connection._tx = await client.beginWriteTx();
    }
    async commitTransaction(connection) {
      if (connection._tx) {
        const tx = connection._tx;
        connection._tx = null;
        await tx.commit();
      }
    }
    async rollbackTransaction(connection) {
      if (connection._tx) {
        const tx = connection._tx;
        connection._tx = null;
        await tx.rollback();
      }
    }
    async releaseConnection() {}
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
