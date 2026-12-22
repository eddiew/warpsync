'use strict';

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;
const RESERVED_TABLE_PREFIXES = ['_sync_', 'sqlite_'];
const RESERVED_INDEX_PREFIXES = ['_sync_', 'idx_sync_', 'sqlite_'];
const VALID_COL_TYPES = new Set(['Text', 'Integer', 'Real', 'Boolean', 'Json', 'Blob']);
const HAS_OWN = Object.prototype.hasOwnProperty;

const DRIZZLE_NAME_SYM = Symbol.for('drizzle:Name');
const DRIZZLE_COLUMNS_SYM = Symbol.for('drizzle:Columns');
const DRIZZLE_ENTITY_KIND_SYM = Symbol.for('drizzle:entityKind');
const DRIZZLE_EXTRA_CONFIG_BUILDER_SYM = Symbol.for('drizzle:ExtraConfigBuilder');
const DRIZZLE_EXTRA_CONFIG_COLUMNS_SYM = Symbol.for('drizzle:ExtraConfigColumns');

const OPTIONAL_SERVER_CONFIG_FIELDS = [
  ['databaseUrl', 'database_url'],
  ['jwtSecret', 'jwt_secret'],
  ['jwtPublicKeyPem', 'jwt_public_key_pem'],
  ['internalSecret', 'internal_secret'],
  ['ringCapacity', 'ring_capacity'],
  ['ringMaxBytes', 'ring_max_bytes'],
  ['snapshotChunkSize', 'snapshot_chunk_size'],
  ['clientQueueCapacity', 'client_queue_capacity'],
  ['fallbackPollMs', 'fallback_poll_ms'],
  ['tailBatchLimit', 'tail_batch_limit'],
  ['outboxRetentionSecs', 'outbox_retention_secs'],
  ['settledRequestRetentionSecs', 'settled_request_retention_secs'],
  ['pruneIntervalSecs', 'prune_interval_secs'],
  ['authCacheTtlSecs', 'auth_cache_ttl_secs'],
  ['authCacheMaxEntries', 'auth_cache_max_entries'],
  ['channels', 'channels'],
  ['yjs', 'yjs'],
];

function assertValidIdentifier(name, label) {
  if (typeof name !== 'string' || !IDENT_RE.test(name)) {
    throw new Error(`Invalid SQL identifier for ${label}: ${JSON.stringify(name)}`);
  }
}

function assertSafeSqlExpr(sql, label) {
  if (typeof sql !== 'string' || sql.trim().length === 0) {
    throw new Error(`${label} must be a non-empty SQL expression`);
  }
  if (sql.includes(';') || sql.includes('--') || sql.includes('/*') || sql.includes('*/')) {
    throw new Error(`${label} contains disallowed SQL syntax (semicolons or comments): ${JSON.stringify(sql)}`);
  }
}

// Shared prototype so chained col.*() builders allocate zero per-column method closures.
const ColumnProto = Object.freeze({
  nullable() {
    return makeColumn(this.colType, true, this.defaultSql, this.sourceName, this.columnExpr);
  },
  notNull() {
    return makeColumn(this.colType, false, this.defaultSql, this.sourceName, this.columnExpr);
  },
  default(sql) {
    if (typeof sql !== 'string' || sql.trim().length === 0) {
      throw new Error('col.default(sql) requires a non-empty SQL literal expression');
    }
    return makeColumn(this.colType, this.isNullable, sql, this.sourceName, this.columnExpr);
  },
  from(pgColumn) {
    assertValidIdentifier(pgColumn, 'col.from(pgColumn)');
    return makeColumn(this.colType, this.isNullable, this.defaultSql, pgColumn, this.columnExpr);
  },
  expr(pgSql) {
    assertSafeSqlExpr(pgSql, 'col.expr(pgSql)');
    return makeColumn(this.colType, this.isNullable, this.defaultSql, this.sourceName, pgSql);
  },
  ts() {
    return makeColumn(this.colType, this.isNullable, this.defaultSql, this.sourceName, this.columnExpr);
  },
});

function makeColumn(colType, isNullable, defaultSql, sourceName, columnExpr) {
  const c = Object.create(ColumnProto);
  c.__warpsyncColumn = true;
  c.colType = colType;
  c.isNullable = Boolean(isNullable);
  c.defaultSql = defaultSql ?? null;
  c.sourceName = sourceName ?? null;
  c.columnExpr = columnExpr ?? null;
  return Object.freeze(c);
}

const col = Object.freeze({
  text() {
    return makeColumn('Text', false, null, null, null);
  },
  integer() {
    return makeColumn('Integer', false, null, null, null);
  },
  real() {
    return makeColumn('Real', false, null, null, null);
  },
  boolean() {
    return makeColumn('Boolean', false, null, null, null);
  },
  json() {
    return makeColumn('Json', false, null, null, null);
  },
  blob() {
    return makeColumn('Blob', false, null, null, null);
  },
});

function defineTable(spec) {
  if (!spec || typeof spec !== 'object') {
    throw new Error('defineTable(spec) requires a specification object');
  }
  assertValidIdentifier(spec.table, 'table');

  const targetTable = spec.targetTable != null ? spec.targetTable : spec.table;
  assertValidIdentifier(targetTable, 'targetTable');
  const lowerTarget = targetTable.toLowerCase();
  for (const prefix of RESERVED_TABLE_PREFIXES) {
    if (lowerTarget.startsWith(prefix)) {
      throw new Error(`targetTable ${JSON.stringify(targetTable)} uses reserved prefix ${JSON.stringify(prefix)}`);
    }
  }

  let idColumns;
  if (spec.idColumn != null && spec.idColumns != null) {
    if (Array.isArray(spec.idColumns) && spec.idColumns.length === 1 && spec.idColumns[0] === spec.idColumn) {
      idColumns = [spec.idColumn];
    } else {
      throw new Error(`table ${JSON.stringify(spec.table)} specifies conflicting idColumn and idColumns`);
    }
  } else if (spec.idColumns != null) {
    if (!Array.isArray(spec.idColumns) || spec.idColumns.length === 0) {
      throw new Error(`table ${JSON.stringify(spec.table)} idColumns must be a non-empty array`);
    }
    idColumns = [...spec.idColumns];
  } else {
    idColumns = [spec.idColumn != null ? spec.idColumn : 'id'];
  }
  for (const idCol of idColumns) {
    assertValidIdentifier(idCol, `table ${spec.table} idColumn`);
  }

  if (spec.pgSliceColumns != null) {
    if (!Array.isArray(spec.pgSliceColumns)) {
      throw new Error(`table ${JSON.stringify(spec.table)} pgSliceColumns must be an array`);
    }
    for (const pgCol of spec.pgSliceColumns) {
      assertValidIdentifier(pgCol, `table ${spec.table} pgSliceColumns`);
    }
  }

  if (!spec.columns || typeof spec.columns !== 'object' || Array.isArray(spec.columns)) {
    throw new Error(`table ${JSON.stringify(spec.table)} requires a columns object`);
  }

  const seenLocal = new Set();
  const seenSource = new Set();
  const normalizedColumns = {};
  const sqliteColumns = [];
  const wireColumns = [];
  const wireColumnSet = new Set();
  const columnExpressions = {};
  const localToWire = Object.create(null);

  for (const idCol of idColumns) {
    if (!wireColumnSet.has(idCol)) {
      wireColumnSet.add(idCol);
      wireColumns.push(idCol);
    }
  }

  for (const [localName, rawCol] of Object.entries(spec.columns)) {
    assertValidIdentifier(localName, `column on table ${targetTable}`);
    if (!rawCol || typeof rawCol !== 'object' || !rawCol.__warpsyncColumn) {
      throw new Error(
        `column ${JSON.stringify(localName)} on table ${JSON.stringify(targetTable)} must be created with col.*()`,
      );
    }
    if (!VALID_COL_TYPES.has(rawCol.colType)) {
      throw new Error(`unsupported colType ${JSON.stringify(rawCol.colType)} on ${targetTable}.${localName}`);
    }

    const lowerLocal = localName.toLowerCase();
    if (seenLocal.has(lowerLocal)) {
      throw new Error(`duplicate column ${JSON.stringify(localName)} on table ${JSON.stringify(targetTable)}`);
    }
    seenLocal.add(lowerLocal);

    const wireName = rawCol.sourceName || localName;
    assertValidIdentifier(wireName, `sourceName on ${targetTable}.${localName}`);
    const lowerWire = wireName.toLowerCase();
    if (seenSource.has(lowerWire)) {
      throw new Error(`duplicate wire column ${JSON.stringify(wireName)} on table ${JSON.stringify(targetTable)}`);
    }
    seenSource.add(lowerWire);

    localToWire[localName] = wireName;
    normalizedColumns[localName] = rawCol;

    // `id` is implicit in WarpSync SQLite (`id TEXT PRIMARY KEY NOT NULL`).
    if (lowerLocal !== 'id') {
      const colDef = {
        name: localName,
        col_type: rawCol.colType,
        nullable: Boolean(rawCol.isNullable),
      };
      if (rawCol.sourceName && rawCol.sourceName !== localName) {
        colDef.source_name = rawCol.sourceName;
      }
      if (rawCol.defaultSql != null) {
        colDef.default_sql = rawCol.defaultSql;
      }
      sqliteColumns.push(colDef);
    }

    if (!wireColumnSet.has(wireName)) {
      wireColumnSet.add(wireName);
      wireColumns.push(wireName);
    }

    if (rawCol.columnExpr != null) {
      assertSafeSqlExpr(rawCol.columnExpr, `column expression on ${targetTable}.${localName}`);
      columnExpressions[wireName] = rawCol.columnExpr;
    }
  }

  const indexes = [];
  const seenIndexNames = new Set();
  if (spec.indexes != null) {
    if (!Array.isArray(spec.indexes)) {
      throw new Error(`table ${JSON.stringify(targetTable)} indexes must be an array`);
    }
    for (const idx of spec.indexes) {
      if (!idx || typeof idx !== 'object') {
        throw new Error(`invalid index definition on table ${JSON.stringify(targetTable)}`);
      }
      assertValidIdentifier(idx.name, `index name on table ${targetTable}`);
      const lowerIdx = idx.name.toLowerCase();
      for (const prefix of RESERVED_INDEX_PREFIXES) {
        if (lowerIdx.startsWith(prefix)) {
          throw new Error(
            `index ${JSON.stringify(idx.name)} on table ${JSON.stringify(targetTable)} uses reserved prefix ${JSON.stringify(prefix)}`,
          );
        }
      }
      if (seenIndexNames.has(lowerIdx)) {
        throw new Error(`duplicate index ${JSON.stringify(idx.name)} on table ${JSON.stringify(targetTable)}`);
      }
      seenIndexNames.add(lowerIdx);
      if (!Array.isArray(idx.columns) || idx.columns.length === 0) {
        throw new Error(`index ${JSON.stringify(idx.name)} on table ${JSON.stringify(targetTable)} must list columns`);
      }
      for (const colName of idx.columns) {
        assertValidIdentifier(colName, `index ${idx.name} column`);
        const lower = colName.toLowerCase();
        if (lower !== 'id' && !seenLocal.has(lower)) {
          throw new Error(
            `index ${JSON.stringify(idx.name)} references unknown column ${JSON.stringify(colName)} on table ${JSON.stringify(targetTable)}`,
          );
        }
      }
      indexes.push({
        name: idx.name,
        columns: [...idx.columns],
        unique: Boolean(idx.unique),
      });
    }
  }

  return Object.freeze({
    __warpsyncTable: true,
    table: spec.table,
    targetTable,
    idColumns: Object.freeze(idColumns),
    columns: Object.freeze(normalizedColumns),
    indexes: Object.freeze(indexes),
    _sqliteTableDef: {
      name: targetTable,
      columns: sqliteColumns,
      indexes,
    },
    _wireColumns: wireColumns,
    _columnExpressions: columnExpressions,
    _localToWire: localToWire,
  });
}

function mapDrizzleColumnToWarpSync(drizzleCol, overrides) {
  const columnType = String(drizzleCol.columnType || '');
  const dataType = String(drizzleCol.dataType || '');

  let base;
  if (overrides && overrides.colType) {
    if (!VALID_COL_TYPES.has(overrides.colType)) {
      throw new Error(`unsupported override colType ${JSON.stringify(overrides.colType)}`);
    }
    base = makeColumn(overrides.colType, false, null, null, null);
  } else if (columnType === 'PgBoolean' || dataType === 'boolean') {
    base = col.boolean();
  } else if (
    columnType === 'PgInteger' ||
    columnType === 'PgSmallInt' ||
    columnType === 'PgSerial' ||
    columnType === 'PgSmallSerial' ||
    columnType === 'PgBigInt53' ||
    columnType === 'PgBigSerial53'
  ) {
    base = col.integer();
  } else if (columnType === 'PgReal' || columnType === 'PgDoublePrecision') {
    base = col.real();
  } else if (
    columnType === 'PgTimestamp' ||
    columnType === 'PgTimestampString' ||
    columnType === 'PgDate' ||
    dataType === 'date'
  ) {
    // WarpSync coerces ISO-8601 Postgres timestamps into epoch-ms numbers for Integer/Real columns.
    base = col.integer();
  } else if (columnType === 'PgJson' || columnType === 'PgJsonb' || dataType === 'json') {
    base = col.json();
  } else if (columnType === 'PgBytea' || dataType === 'buffer') {
    base = col.blob();
  } else {
    base = col.text();
  }

  if (!drizzleCol.notNull && !drizzleCol.primary) {
    base = base.nullable();
  }

  const pgName = drizzleCol.name;
  if (overrides && overrides.from) {
    base = base.from(overrides.from);
  } else if (typeof pgName === 'string' && pgName.length > 0) {
    base = base.from(pgName);
  }

  if (overrides && overrides.nullable !== undefined) {
    base = overrides.nullable ? base.nullable() : base.notNull();
  }
  if (overrides && overrides.defaultSql != null) {
    base = base.default(overrides.defaultSql);
  }
  if (overrides && overrides.expr != null) {
    base = base.expr(overrides.expr);
  }

  return base;
}

function extractDrizzleCompositePk(drizzleTable, rawCols) {
  const builder = drizzleTable[DRIZZLE_EXTRA_CONFIG_BUILDER_SYM];
  if (typeof builder !== 'function') return [];
  const arg = drizzleTable[DRIZZLE_EXTRA_CONFIG_COLUMNS_SYM] || rawCols;
  let extra;
  try {
    extra = builder(arg);
  } catch {
    return [];
  }
  if (!extra || typeof extra !== 'object') return [];
  const items = Array.isArray(extra) ? extra : Object.values(extra);
  for (const item of items) {
    if (!item || typeof item !== 'object' || !item.constructor) continue;
    const entityKind = item.constructor[DRIZZLE_ENTITY_KIND_SYM];
    const isPkBuilder =
      entityKind === 'PgPrimaryKeyBuilder' ||
      entityKind === 'PrimaryKeyBuilder' ||
      item.constructor.name === 'PrimaryKeyBuilder';
    if (isPkBuilder && Array.isArray(item.columns) && item.columns.length > 0) {
      const names = item.columns
        .map((c) => c && c.name)
        .filter((n) => typeof n === 'string' && n.length > 0);
      if (names.length === item.columns.length) return names;
    }
  }
  return [];
}

/**
 * Converts a Drizzle `pgTable` object into a WarpSync table definition without requiring
 * `drizzle-orm` as a runtime dependency.
 */
function fromDrizzleTable(drizzleTable, options = {}) {
  if (!drizzleTable || typeof drizzleTable !== 'object') {
    throw new Error('fromDrizzleTable(drizzleTable, options?) requires a Drizzle pgTable object');
  }
  const pgTableName =
    drizzleTable[DRIZZLE_NAME_SYM] ||
    (drizzleTable._ && drizzleTable._.name);
  const rawCols =
    drizzleTable[DRIZZLE_COLUMNS_SYM] ||
    (drizzleTable._ && drizzleTable._.columns);

  if (typeof pgTableName !== 'string' || !rawCols || typeof rawCols !== 'object') {
    throw new Error('fromDrizzleTable expected a Drizzle pgTable with drizzle:Name and drizzle:Columns symbols');
  }

  const pickSet = Array.isArray(options.pick) ? new Set(options.pick) : null;
  if (pickSet) {
    for (const k of pickSet) {
      if (!HAS_OWN.call(rawCols, k)) {
        throw new Error(`fromDrizzleTable pick references unknown column ${JSON.stringify(k)} on table ${JSON.stringify(pgTableName)}`);
      }
    }
  }
  const omitSet = Array.isArray(options.omit) ? new Set(options.omit) : null;
  if (omitSet) {
    for (const k of omitSet) {
      if (!HAS_OWN.call(rawCols, k)) {
        throw new Error(`fromDrizzleTable omit references unknown column ${JSON.stringify(k)} on table ${JSON.stringify(pgTableName)}`);
      }
    }
  }
  const colOverrides = options.columns || {};
  for (const k of Object.keys(colOverrides)) {
    if (!HAS_OWN.call(rawCols, k)) {
      throw new Error(`fromDrizzleTable columns override references unknown column ${JSON.stringify(k)} on table ${JSON.stringify(pgTableName)}`);
    }
  }
  const extraColumns = options.extraColumns || {};

  const primaryPgCols = [];
  const columns = {};

  for (const [propName, dCol] of Object.entries(rawCols)) {
    if (dCol && dCol.primary && typeof dCol.name === 'string') {
      primaryPgCols.push(dCol.name);
    }
    if (pickSet && !pickSet.has(propName)) continue;
    if (omitSet && omitSet.has(propName)) continue;

    const override = colOverrides[propName];
    if (override && override.__warpsyncColumn) {
      columns[propName] = override;
    } else {
      columns[propName] = mapDrizzleColumnToWarpSync(dCol || {}, override);
    }
  }

  for (const [propName, extraCol] of Object.entries(extraColumns)) {
    columns[propName] = extraCol;
  }

  const compositePkCols = primaryPgCols.length === 0 ? extractDrizzleCompositePk(drizzleTable, rawCols) : [];
  const resolvedPkCols = primaryPgCols.length > 0 ? primaryPgCols : compositePkCols;

  const tableSpec = {
    table: pgTableName,
    columns,
  };
  if (options.targetTable != null) {
    tableSpec.targetTable = options.targetTable;
  }
  if (options.idColumns != null) {
    tableSpec.idColumns = options.idColumns;
  } else if (options.idColumn != null) {
    tableSpec.idColumn = options.idColumn;
  } else if (resolvedPkCols.length > 1) {
    tableSpec.idColumns = resolvedPkCols;
  } else if (resolvedPkCols.length === 1) {
    tableSpec.idColumn = resolvedPkCols[0];
  }
  if (options.indexes != null) {
    tableSpec.indexes = options.indexes;
  }

  return defineTable(tableSpec);
}

function resolveSliceKind(sliceKey, declaredKind) {
  const hasColon = sliceKey.includes(':');
  if (declaredKind == null) {
    return hasColon ? 'exact' : 'prefix';
  }
  if (declaredKind !== 'exact' && declaredKind !== 'prefix') {
    throw new Error(
      `slice ${JSON.stringify(sliceKey)} has invalid kind ${JSON.stringify(declaredKind)} (expected "prefix" or "exact")`,
    );
  }
  if (declaredKind === 'exact' && !hasColon) {
    throw new Error(`exact slice ${JSON.stringify(sliceKey)} must contain ':' (e.g. "releases:all")`);
  }
  if (declaredKind === 'prefix' && hasColon) {
    throw new Error(`prefix slice ${JSON.stringify(sliceKey)} must not contain ':'`);
  }
  return declaredKind;
}

function resolveSliceEntry(sliceKey, kind, entry, tablesMap) {
  const normalized = typeof entry === 'string' ? { table: entry } : entry;
  if (!normalized || typeof normalized !== 'object' || typeof normalized.table !== 'string') {
    throw new Error(`slice ${JSON.stringify(sliceKey)} has an invalid table entry`);
  }
  const tableDef = tablesMap[normalized.table];
  if (!tableDef) {
    throw new Error(
      `slice ${JSON.stringify(sliceKey)} references unknown table key ${JSON.stringify(normalized.table)}`,
    );
  }

  let sliceColumns;
  if (normalized.sliceColumn != null && normalized.sliceColumns != null) {
    if (
      Array.isArray(normalized.sliceColumns) &&
      ((normalized.sliceColumn === '' && normalized.sliceColumns.length === 0) ||
        (normalized.sliceColumns.length === 1 && normalized.sliceColumns[0] === normalized.sliceColumn))
    ) {
      sliceColumns = [...normalized.sliceColumns];
    } else {
      throw new Error(
        `slice ${JSON.stringify(sliceKey)} table ${JSON.stringify(normalized.table)} specifies conflicting sliceColumn and sliceColumns`,
      );
    }
  } else if (normalized.sliceColumns != null) {
    if (!Array.isArray(normalized.sliceColumns)) {
      throw new Error(`slice ${JSON.stringify(sliceKey)} sliceColumns must be an array`);
    }
    sliceColumns = [...normalized.sliceColumns];
  } else if (normalized.sliceColumn != null) {
    sliceColumns = normalized.sliceColumn === '' ? [] : [normalized.sliceColumn];
  } else {
    sliceColumns = [];
  }

  for (const colName of sliceColumns) {
    assertValidIdentifier(colName, `slice ${sliceKey} sliceColumn`);
  }

  if (normalized.filterSql != null) {
    assertSafeSqlExpr(normalized.filterSql, `slice ${sliceKey} filterSql`);
  }

  if (normalized.staticSliceValue != null) {
    if (typeof normalized.staticSliceValue !== 'string' || normalized.staticSliceValue.trim().length === 0) {
      throw new Error(`slice ${JSON.stringify(sliceKey)} staticSliceValue must be a non-empty string`);
    }
    if (kind === 'exact') {
      throw new Error(`exact slice ${JSON.stringify(sliceKey)} cannot set staticSliceValue`);
    }
  }

  const pgConfig = {
    table: tableDef.table,
  };
  if (tableDef.targetTable !== tableDef.table) {
    pgConfig.target_table = tableDef.targetTable;
  }
  if (tableDef.idColumns.length === 1) {
    pgConfig.id_column = tableDef.idColumns[0];
  } else {
    pgConfig.id_columns = [...tableDef.idColumns];
  }
  pgConfig.columns = [...tableDef._wireColumns];

  if (sliceColumns.length === 1) {
    pgConfig.slice_column = sliceColumns[0];
  } else if (sliceColumns.length > 1 || (kind === 'prefix' && sliceColumns.length === 0)) {
    pgConfig.slice_columns = sliceColumns;
  }

  if (normalized.filterSql != null) {
    pgConfig.filter_sql = normalized.filterSql;
  }
  if (normalized.staticSliceValue != null) {
    pgConfig.static_slice_value = normalized.staticSliceValue;
  }
  const exprKeys = Object.keys(tableDef._columnExpressions);
  if (exprKeys.length > 0) {
    pgConfig.column_expressions = { ...tableDef._columnExpressions };
  }

  return {
    tableKey: normalized.table,
    targetTable: tableDef.targetTable,
    sliceArity: sliceColumns.length,
    staticSliceValue: normalized.staticSliceValue ?? null,
    pgConfig,
  };
}

function buildSliceMode(kind, resolvedEntries) {
  if (kind === 'exact') {
    return { kind: 'exact' };
  }
  let arity = null;
  let allStatic = true;
  let staticValue = null;
  for (const r of resolvedEntries) {
    if (r.sliceArity > 0) {
      allStatic = false;
      if (arity === null) {
        arity = r.sliceArity;
      } else if (arity !== r.sliceArity) {
        arity = -1; // mixed arities within one prefix slice
      }
    } else if (staticValue === null) {
      staticValue = r.staticSliceValue || 'global';
    }
  }
  if (allStatic) {
    return { kind: 'prefix_static', defaultValue: staticValue || 'global' };
  }
  return { kind: 'prefix_dynamic', arity: arity > 0 ? arity : null };
}

function cloneSliceMap(sliceMap) {
  const out = {};
  for (const [k, list] of Object.entries(sliceMap)) {
    out[k] = list.map((t) => {
      const copy = { ...t, columns: [...t.columns] };
      if (t.id_columns) copy.id_columns = [...t.id_columns];
      if (t.slice_columns) copy.slice_columns = [...t.slice_columns];
      if (t.column_expressions) copy.column_expressions = { ...t.column_expressions };
      return copy;
    });
  }
  return out;
}

function copyLocalRow(tbl, fields, mode) {
  if (!fields || typeof fields !== 'object' || Array.isArray(fields)) {
    throw new Error(`${mode}(${JSON.stringify(tbl.targetTable)}, ...) expects a plain row object`);
  }
  const localToWire = tbl._localToWire;
  const out = {};
  for (const k in fields) {
    if (!HAS_OWN.call(fields, k)) continue;
    const v = fields[k];
    if (v === undefined) continue;
    if (k !== 'id' && !(k in localToWire)) {
      throw new Error(`Unknown column ${JSON.stringify(k)} on table ${JSON.stringify(tbl.targetTable)}`);
    }
    out[k] = v;
  }
  return out;
}

function copyWireRow(tbl, fields, mode) {
  if (!fields || typeof fields !== 'object' || Array.isArray(fields)) {
    throw new Error(`${mode}(${JSON.stringify(tbl.targetTable)}, ...) expects a plain row object`);
  }
  const localToWire = tbl._localToWire;
  const out = {};
  for (const k in fields) {
    if (!HAS_OWN.call(fields, k)) continue;
    const v = fields[k];
    if (v === undefined) continue;
    if (k === 'id') {
      if ('id' in localToWire) {
        out[localToWire.id] = v;
      } else if (tbl.idColumns.length === 1) {
        out[tbl.idColumns[0]] = v;
      }
      continue;
    }
    const wireKey = localToWire[k];
    if (wireKey === undefined) {
      throw new Error(`Unknown column ${JSON.stringify(k)} on table ${JSON.stringify(tbl.targetTable)}`);
    }
    out[wireKey] = v;
  }
  return out;
}

function defineWarpSync(definition) {
  if (!definition || typeof definition !== 'object') {
    throw new Error('defineWarpSync(definition) requires a definition object');
  }
  if (!definition.tables || typeof definition.tables !== 'object' || Array.isArray(definition.tables)) {
    throw new Error('defineWarpSync requires a tables map');
  }
  if (!definition.slices || typeof definition.slices !== 'object' || Array.isArray(definition.slices)) {
    throw new Error('defineWarpSync requires a slices map');
  }

  const tablesMap = Object.create(null);
  const seenTargetTables = new Set();
  const seenIndexes = new Set();
  const sqliteTables = [];

  for (const [key, tbl] of Object.entries(definition.tables)) {
    if (!tbl || !tbl.__warpsyncTable) {
      throw new Error(`table ${JSON.stringify(key)} must be created with defineTable() or fromDrizzleTable()`);
    }
    const lowerTarget = tbl.targetTable.toLowerCase();
    if (seenTargetTables.has(lowerTarget)) {
      throw new Error(`duplicate local SQLite table name ${JSON.stringify(tbl.targetTable)}`);
    }
    seenTargetTables.add(lowerTarget);

    for (const idx of tbl.indexes) {
      const lowerIdx = idx.name.toLowerCase();
      if (seenIndexes.has(lowerIdx)) {
        throw new Error(`duplicate SQLite index name ${JSON.stringify(idx.name)} across schema`);
      }
      seenIndexes.add(lowerIdx);
    }

    tablesMap[key] = tbl;
    sqliteTables.push({
      name: tbl._sqliteTableDef.name,
      columns: tbl._sqliteTableDef.columns.map((c) => ({ ...c })),
      indexes: tbl._sqliteTableDef.indexes.map((i) => ({ ...i, columns: [...i.columns] })),
    });
  }

  const prefixSlices = {};
  const exactSlices = {};
  const sliceAuthSql = {};
  const sliceTables = {};
  const sliceModes = Object.create(null);
  const snapshotSlices = [];
  let snapshotExtraAuthSql = null;

  for (const [sliceKey, sliceDef] of Object.entries(definition.slices)) {
    if (!sliceKey || typeof sliceKey !== 'string') {
      throw new Error('slice key must be a non-empty string');
    }
    if (!sliceDef || typeof sliceDef !== 'object') {
      throw new Error(`slice ${JSON.stringify(sliceKey)} must be an object`);
    }
    const kind = resolveSliceKind(sliceKey, sliceDef.kind);

    if (!Array.isArray(sliceDef.tables) || sliceDef.tables.length === 0) {
      throw new Error(`slice ${JSON.stringify(sliceKey)} must list at least one table`);
    }

    const resolvedEntries = [];
    const clonedEntries = [];
    const pgTables = [];
    const ownedTables = [];
    const ownedSet = new Set();

    for (const entry of sliceDef.tables) {
      const resolved = resolveSliceEntry(sliceKey, kind, entry, tablesMap);
      resolvedEntries.push(resolved);
      clonedEntries.push(
        typeof entry === 'string'
          ? { table: entry }
          : {
              ...entry,
              ...(Array.isArray(entry.sliceColumns) ? { sliceColumns: [...entry.sliceColumns] } : {}),
            },
      );
      pgTables.push(resolved.pgConfig);
      if (!ownedSet.has(resolved.targetTable)) {
        ownedSet.add(resolved.targetTable);
        ownedTables.push(resolved.targetTable);
      }
    }

    if (kind === 'exact') {
      exactSlices[sliceKey] = pgTables;
    } else {
      prefixSlices[sliceKey] = pgTables;
    }
    sliceTables[sliceKey] = ownedTables;
    sliceModes[sliceKey] = buildSliceMode(kind, resolvedEntries);

    if (sliceDef.authSql != null) {
      assertSafeSqlExpr(sliceDef.authSql, `slice ${sliceKey} authSql`);
      sliceAuthSql[sliceKey] = sliceDef.authSql;
    }

    snapshotSlices.push({
      sliceKey,
      kind,
      authSql: sliceDef.authSql ?? null,
      entries: clonedEntries,
    });
  }

  if (definition.extraAuthSql && typeof definition.extraAuthSql === 'object') {
    snapshotExtraAuthSql = {};
    for (const [k, sql] of Object.entries(definition.extraAuthSql)) {
      assertSafeSqlExpr(sql, `extraAuthSql[${JSON.stringify(k)}]`);
      sliceAuthSql[k] = sql;
      snapshotExtraAuthSql[k] = sql;
    }
  }

  const schema = { tables: sqliteTables };

  function getTableOrThrow(tableKey) {
    const tbl = tablesMap[tableKey];
    if (!tbl) {
      throw new Error(`Unknown WarpSync table key: ${JSON.stringify(tableKey)}`);
    }
    return tbl;
  }

  function sliceId(name, ...parts) {
    const mode = sliceModes[name];
    if (!mode) {
      throw new Error(`Unknown WarpSync slice: ${JSON.stringify(name)}`);
    }
    if (mode.kind === 'exact') {
      if (parts.length > 0) {
        throw new Error(`Exact slice ${JSON.stringify(name)} does not take suffix parts`);
      }
      return name;
    }
    if (mode.kind === 'prefix_static' && parts.length === 0) {
      return `${name}:${mode.defaultValue}`;
    }
    if (parts.length === 0) {
      throw new Error(`Prefix slice ${JSON.stringify(name)} requires at least one suffix part`);
    }
    if (mode.kind === 'prefix_dynamic' && mode.arity !== null && parts.length !== mode.arity) {
      throw new Error(
        `Prefix slice ${JSON.stringify(name)} expects ${mode.arity} suffix part(s), got ${parts.length}`,
      );
    }
    if (parts.length === 1) {
      const s = String(parts[0]);
      if (s.length === 0 || s.includes(':')) {
        throw new Error(`Invalid slice part ${JSON.stringify(parts[0])} for slice ${JSON.stringify(name)}`);
      }
      return `${name}:${s}`;
    }
    let out = name;
    for (let i = 0; i < parts.length; i++) {
      const s = String(parts[i]);
      if (s.length === 0 || s.includes(':')) {
        throw new Error(`Invalid slice part ${JSON.stringify(parts[i])} for slice ${JSON.stringify(name)}`);
      }
      out += ':' + s;
    }
    return out;
  }

  function upsert(tableKey, id, row) {
    const tbl = getTableOrThrow(tableKey);
    if (typeof id !== 'string' || id.length === 0) {
      throw new Error('upsert requires a non-empty string id');
    }
    return {
      op: 'upsert',
      table: tbl.targetTable,
      id,
      row: copyLocalRow(tbl, row, 'upsert'),
    };
  }

  function patch(tableKey, id, fields) {
    const tbl = getTableOrThrow(tableKey);
    if (typeof id !== 'string' || id.length === 0) {
      throw new Error('patch requires a non-empty string id');
    }
    return {
      op: 'patch',
      table: tbl.targetTable,
      id,
      fields: copyLocalRow(tbl, fields, 'patch'),
    };
  }

  function del(tableKey, id) {
    const tbl = getTableOrThrow(tableKey);
    if (typeof id !== 'string' || id.length === 0) {
      throw new Error('del requires a non-empty string id');
    }
    return {
      op: 'delete',
      table: tbl.targetTable,
      id,
    };
  }

  function wireUpsert(tableKey, id, row) {
    const tbl = getTableOrThrow(tableKey);
    if (typeof id !== 'string' || id.length === 0) {
      throw new Error('wireUpsert requires a non-empty string id');
    }
    return {
      op: 'upsert',
      table: tbl.targetTable,
      id,
      row: copyWireRow(tbl, row, 'wireUpsert'),
    };
  }

  function wirePatch(tableKey, id, fields) {
    const tbl = getTableOrThrow(tableKey);
    if (typeof id !== 'string' || id.length === 0) {
      throw new Error('wirePatch requires a non-empty string id');
    }
    return {
      op: 'patch',
      table: tbl.targetTable,
      id,
      fields: copyWireRow(tbl, fields, 'wirePatch'),
    };
  }

  function toServerConfig(options = {}) {
    const cfg = {
      bind_addr: options.bindAddr ?? options.bind_addr ?? '127.0.0.1:4040',
      auto_migrate: options.autoMigrate ?? options.auto_migrate ?? true,
      auto_manage_triggers: options.autoManageTriggers ?? options.auto_manage_triggers ?? true,
      verify_triggers: options.verifyTriggers ?? options.verify_triggers ?? true,
      listen_notify: options.listenNotify ?? options.listen_notify ?? true,
      notify_on_write: options.notifyOnWrite ?? options.notify_on_write ?? true,
    };

    for (let i = 0; i < OPTIONAL_SERVER_CONFIG_FIELDS.length; i++) {
      const [camel, snake] = OPTIONAL_SERVER_CONFIG_FIELDS[i];
      const val = options[camel] !== undefined ? options[camel] : options[snake];
      if (val !== undefined) {
        cfg[snake] = val;
      }
    }

    if (Object.keys(prefixSlices).length > 0) {
      cfg.prefix_slices = cloneSliceMap(prefixSlices);
    }
    if (Object.keys(exactSlices).length > 0) {
      cfg.exact_slices = cloneSliceMap(exactSlices);
    }
    if (Object.keys(sliceAuthSql).length > 0) {
      cfg.slice_auth_sql = { ...sliceAuthSql };
    }

    return cfg;
  }

  function subset(tableKeys) {
    if (!Array.isArray(tableKeys) || tableKeys.length === 0) {
      throw new Error('subset(tableKeys) requires a non-empty array of table keys');
    }
    const pickedTables = {};
    const pickedSet = new Set();
    for (const key of tableKeys) {
      const tbl = getTableOrThrow(key);
      pickedTables[key] = tbl;
      pickedSet.add(key);
    }

    const pickedSlices = {};
    for (let i = 0; i < snapshotSlices.length; i++) {
      const s = snapshotSlices[i];
      const keptEntries = [];
      for (let j = 0; j < s.entries.length; j++) {
        const entry = s.entries[j];
        if (pickedSet.has(entry.table)) {
          keptEntries.push(entry);
        }
      }
      if (keptEntries.length > 0) {
        pickedSlices[s.sliceKey] = {
          kind: s.kind,
          ...(s.authSql != null ? { authSql: s.authSql } : {}),
          tables: keptEntries,
        };
      }
    }

    return defineWarpSync({
      tables: pickedTables,
      slices: pickedSlices,
      ...(snapshotExtraAuthSql ? { extraAuthSql: { ...snapshotExtraAuthSql } } : {}),
    });
  }

  return Object.freeze({
    tables: Object.freeze({ ...tablesMap }),
    schema,
    sliceTables,
    subset,
    sliceId,
    upsert,
    patch,
    del,
    wireUpsert,
    wirePatch,
    toServerConfig,
  });
}

module.exports = {
  col,
  defineTable,
  fromDrizzleTable,
  defineWarpSync,
};
