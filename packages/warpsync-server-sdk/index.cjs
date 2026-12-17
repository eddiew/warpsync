'use strict';

const crypto = require('node:crypto');

/**
 * Exact DDL statements for the WarpSync Postgres outbox and retention metadata tables.
 * Matches `crates/warpsync-postgres/src/schema.rs` (`MIGRATION_SQL`).
 */
const WARPSYNC_MIGRATION_SQL = `
CREATE TABLE IF NOT EXISTS sync_outbox (
    xid BIGINT NOT NULL,
    slice TEXT NOT NULL,
    ops JSONB NOT NULL,
    request_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (xid, slice)
);

CREATE INDEX IF NOT EXISTS idx_sync_outbox_slice_xid
    ON sync_outbox (slice, xid);

CREATE TABLE IF NOT EXISTS sync_outbox_meta (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    retention_floor BIGINT NOT NULL DEFAULT 0
);

INSERT INTO sync_outbox_meta (id, retention_floor)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS sync_settled_requests (
    slice TEXT NOT NULL,
    request_id TEXT NOT NULL,
    xid BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (slice, request_id)
);

CREATE INDEX IF NOT EXISTS idx_sync_settled_requests_slice_xid
    ON sync_settled_requests (slice, xid);

CREATE TABLE IF NOT EXISTS sync_trigger_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
`;

const INSERT_OUTBOX_SQL = `
INSERT INTO sync_outbox (xid, slice, ops, request_id)
VALUES (pg_current_xact_id()::text::bigint, $1, $2::jsonb, $3)
ON CONFLICT (xid, slice) DO UPDATE
SET ops = sync_outbox.ops || EXCLUDED.ops,
    request_id = COALESCE(sync_outbox.request_id, EXCLUDED.request_id)
RETURNING xid
`.trim();

const INSERT_SETTLED_REQUEST_SQL = `
INSERT INTO sync_settled_requests (slice, request_id, xid)
VALUES ($1, $2, $3::bigint)
ON CONFLICT (slice, request_id) DO NOTHING
`.trim();

const SET_REQUEST_ID_SQL = `SELECT set_config('warpsync.request_id', $1, true)`;

const SUPPRESS_OUTBOX_SQL = `SELECT set_config('warpsync.suppress_outbox', '1', true)`;

function upsert(table, id, row) {
  if (typeof table !== 'string' || table.length === 0) {
    throw new TypeError('upsert: table must be a non-empty string');
  }
  if (typeof id !== 'string' || id.length === 0) {
    throw new TypeError('upsert: id must be a non-empty string');
  }
  if (!row || typeof row !== 'object' || Array.isArray(row)) {
    throw new TypeError('upsert: row must be a plain object');
  }
  return { op: 'upsert', table, id, row };
}

function patch(table, id, fields) {
  if (typeof table !== 'string' || table.length === 0) {
    throw new TypeError('patch: table must be a non-empty string');
  }
  if (typeof id !== 'string' || id.length === 0) {
    throw new TypeError('patch: id must be a non-empty string');
  }
  if (!fields || typeof fields !== 'object' || Array.isArray(fields)) {
    throw new TypeError('patch: fields must be a plain object');
  }
  return { op: 'patch', table, id, fields };
}

function del(table, id) {
  if (typeof table !== 'string' || table.length === 0) {
    throw new TypeError('del: table must be a non-empty string');
  }
  if (typeof id !== 'string' || id.length === 0) {
    throw new TypeError('del: id must be a non-empty string');
  }
  return { op: 'delete', table, id };
}

function normalizeQueryFn(query, depth = 0) {
  if (query && typeof query.query === 'function') {
    return (sql, params) => query.query(sql, params);
  }
  if (query && typeof query.unsafe === 'function') {
    return (sql, params) => query.unsafe(sql, params);
  }
  if (typeof query === 'function') {
    return query;
  }
  if (depth < 2 && query && typeof query === 'object') {
    const session = query.session || (query._ && query._.session);
    if (session && session.client && session.client !== query) {
      return normalizeQueryFn(session.client, depth + 1);
    }
    if (session && typeof session.prepareQuery === 'function') {
      return (sql, params) =>
        session
          .prepareQuery(
            { sql, params: params ? Array.from(params) : [] },
            undefined,
            undefined,
            false,
          )
          .execute();
    }
    if (query.$client && query.$client !== query) {
      return normalizeQueryFn(query.$client, depth + 1);
    }
  }
  throw new TypeError(
    'query must be a function (sql, params) => Promise<result>, a pg client ({ query }), a postgres.js client ({ unsafe }), or a Drizzle transaction',
  );
}

function extractXid(result) {
  let firstRow;
  if (Array.isArray(result)) {
    firstRow = result[0];
  } else if (result && Array.isArray(result.rows)) {
    firstRow = result.rows[0];
  } else if (result && typeof result === 'object') {
    firstRow = result;
  }

  let raw;
  if (firstRow && typeof firstRow === 'object') {
    if ('xid' in firstRow) {
      raw = firstRow.xid;
    } else if (Array.isArray(firstRow)) {
      raw = firstRow[0];
    } else {
      const vals = Object.values(firstRow);
      if (vals.length === 1) {
        raw = vals[0];
      }
    }
  } else if (typeof firstRow === 'bigint' || typeof firstRow === 'number' || typeof firstRow === 'string') {
    raw = firstRow;
  }

  if (typeof raw === 'bigint') {
    return raw;
  }
  if (typeof raw === 'number' && Number.isSafeInteger(raw)) {
    return BigInt(raw);
  }
  if (typeof raw === 'string' && /^-?\d+$/.test(raw.trim())) {
    return BigInt(raw.trim());
  }

  throw new Error(
    `writeSyncOutbox: expected RETURNING xid row from Postgres query, got ${JSON.stringify(result)}`,
  );
}

async function writeSyncOutbox(query, options) {
  const exec = normalizeQueryFn(query);
  if (!options || typeof options !== 'object') {
    throw new TypeError('writeSyncOutbox: options object is required');
  }
  const { slice, ops, requestId } = options;
  if (typeof slice !== 'string' || slice.length === 0) {
    throw new TypeError('writeSyncOutbox: slice must be a non-empty string');
  }
  if (!Array.isArray(ops)) {
    throw new TypeError('writeSyncOutbox: ops must be an array of RowOp');
  }

  const normalizedRequestId =
    requestId !== undefined && requestId !== null && requestId !== ''
      ? String(requestId)
      : null;

  const outboxResult = await exec(INSERT_OUTBOX_SQL, [
    slice,
    JSON.stringify(ops),
    normalizedRequestId,
  ]);
  const xid = extractXid(outboxResult);

  if (normalizedRequestId !== null) {
    await exec(INSERT_SETTLED_REQUEST_SQL, [slice, normalizedRequestId, xid.toString()]);
  }

  return xid;
}

class TxOutboxCollector {
  constructor(requestId = null) {
    this._requestId =
      requestId !== undefined && requestId !== null && requestId !== ''
        ? String(requestId)
        : null;
    this._entries = new Map();
  }

  setRequestId(requestId) {
    this._requestId =
      requestId !== undefined && requestId !== null && requestId !== ''
        ? String(requestId)
        : null;
    return this;
  }

  push(slice, op) {
    if (typeof slice !== 'string' || slice.length === 0) {
      throw new TypeError('TxOutboxCollector.push: slice must be a non-empty string');
    }
    if (!op || typeof op !== 'object') {
      throw new TypeError('TxOutboxCollector.push: op must be a RowOp object');
    }
    let list = this._entries.get(slice);
    if (!list) {
      list = [];
      this._entries.set(slice, list);
    }
    list.push(op);
    return this;
  }

  extend(slice, ops) {
    if (typeof slice !== 'string' || slice.length === 0) {
      throw new TypeError('TxOutboxCollector.extend: slice must be a non-empty string');
    }
    if (!ops || typeof ops[Symbol.iterator] !== 'function') {
      throw new TypeError('TxOutboxCollector.extend: ops must be iterable');
    }
    for (const op of ops) {
      this.push(slice, op);
    }
    return this;
  }

  isEmpty() {
    return this._entries.size === 0;
  }

  sliceCount() {
    return this._entries.size;
  }

  opCount() {
    let total = 0;
    for (const ops of this._entries.values()) {
      total += ops.length;
    }
    return total;
  }

  clear() {
    this._entries.clear();
  }

  async flush(query) {
    if (this._entries.size === 0) {
      return null;
    }
    const exec = normalizeQueryFn(query);
    const slices = Array.from(this._entries.keys()).sort();
    let xid = null;

    for (const slice of slices) {
      const ops = this._entries.get(slice);
      if (!ops || ops.length === 0) {
        continue;
      }
      xid = await writeSyncOutbox(exec, {
        slice,
        ops,
        requestId: this._requestId,
      });
    }

    this._entries.clear();
    return xid;
  }
}

async function setRequestId(tx, requestId) {
  const exec = normalizeQueryFn(tx);
  if (requestId !== undefined && requestId !== null && typeof requestId !== 'string') {
    throw new TypeError('setRequestId: requestId must be a string, null, or undefined');
  }
  const value = requestId === undefined || requestId === null ? '' : requestId;
  await exec(SET_REQUEST_ID_SQL, [value]);
}

async function withRequestId(tx, requestId, fn) {
  if (typeof fn !== 'function') {
    throw new TypeError('withRequestId: fn must be a function');
  }
  if (requestId !== undefined && requestId !== null && typeof requestId !== 'string') {
    throw new TypeError('withRequestId: requestId must be a string, null, or undefined');
  }
  if (requestId !== undefined && requestId !== null && requestId !== '') {
    await setRequestId(tx, requestId);
  } else {
    normalizeQueryFn(tx);
  }
  return await fn(tx);
}

async function suppressOutbox(tx) {
  const exec = normalizeQueryFn(tx);
  await exec(SUPPRESS_OUTBOX_SQL, []);
}

function normalizeBaseUrl(serverUrl) {
  if (typeof serverUrl !== 'string' || serverUrl.trim().length === 0) {
    throw new TypeError('serverUrl must be a non-empty URL string');
  }
  return serverUrl.trim().replace(/\/+$/, '');
}

async function postInternal(serverUrl, endpointPath, body, internalSecret) {
  const url = `${normalizeBaseUrl(serverUrl)}${endpointPath}`;
  const headers = {};
  if (internalSecret !== undefined && internalSecret !== null && String(internalSecret).length > 0) {
    headers.Authorization = `Bearer ${String(internalSecret)}`;
  }

  const init = { method: 'POST', headers };
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
    init.body = JSON.stringify(body);
  }

  const res = await fetch(url, init);
  if (!res.ok) {
    const text = await res.text().catch(() => '');
    throw new Error(
      `WarpSync internal request POST ${endpointPath} failed with HTTP ${res.status}${text ? `: ${text}` : ''}`,
    );
  }
  const contentType = res.headers.get('content-type') || '';
  if (contentType.includes('application/json')) {
    return res.json();
  }
  return { ok: true };
}

async function notifyWakeup(serverUrl, internalSecret) {
  return postInternal(serverUrl, '/internal/wakeup', undefined, internalSecret);
}

async function revokeSlice(serverUrl, options, internalSecret) {
  if (!options || typeof options !== 'object') {
    throw new TypeError('revokeSlice: options object with { slice } is required');
  }
  const { slice, clientId } = options;
  if (typeof slice !== 'string' || slice.length === 0) {
    throw new TypeError('revokeSlice: slice must be a non-empty string');
  }
  const payload =
    clientId !== undefined && clientId !== null && String(clientId).length > 0
      ? { slice, client_id: String(clientId) }
      : { slice };
  return postInternal(serverUrl, '/internal/revoke', payload, internalSecret);
}

function signSliceJwt(options) {
  if (!options || typeof options !== 'object') {
    throw new TypeError('signSliceJwt: options object is required');
  }
  const { secret, subject, slices, ttlSecs = 3600, nowSecs } = options;

  const isValidSecret =
    (typeof secret === 'string' && secret.length > 0) ||
    (secret instanceof Uint8Array && secret.byteLength > 0);
  if (!isValidSecret) {
    throw new TypeError('signSliceJwt: secret must be a non-empty string or Uint8Array');
  }
  if (typeof subject !== 'string' || subject.length === 0) {
    throw new TypeError('signSliceJwt: subject must be a non-empty string');
  }
  if (!Array.isArray(slices) || !slices.every((s) => typeof s === 'string')) {
    throw new TypeError('signSliceJwt: slices must be an array of strings');
  }
  if (typeof ttlSecs !== 'number' || !Number.isFinite(ttlSecs) || ttlSecs <= 0) {
    throw new TypeError('signSliceJwt: ttlSecs must be a positive finite number');
  }

  const baseNowSecs =
    nowSecs !== undefined
      ? Math.floor(nowSecs)
      : Math.floor(Date.now() / 1000);
  if (!Number.isFinite(baseNowSecs)) {
    throw new TypeError('signSliceJwt: nowSecs must be a finite number');
  }

  const exp = baseNowSecs + Math.floor(ttlSecs);
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const payload = Buffer.from(
    JSON.stringify({
      sub: subject,
      slices: [...slices],
      exp,
    }),
  ).toString('base64url');

  const signingInput = `${header}.${payload}`;
  const signature = crypto
    .createHmac('sha256', secret)
    .update(signingInput)
    .digest('base64url');

  return `${signingInput}.${signature}`;
}

function signIdentityJwt(secret, subject, ttlSeconds = 900) {
  const isValidSecret =
    (typeof secret === 'string' && secret.length > 0) ||
    (secret instanceof Uint8Array && secret.byteLength > 0);
  if (!isValidSecret) {
    throw new TypeError('signIdentityJwt: secret must be a non-empty string or Uint8Array');
  }
  if (typeof subject !== 'string' || subject.length === 0) {
    throw new TypeError('signIdentityJwt: subject must be a non-empty string');
  }
  if (typeof ttlSeconds !== 'number' || !Number.isFinite(ttlSeconds) || ttlSeconds <= 0) {
    throw new TypeError('signIdentityJwt: ttlSeconds must be a positive finite number');
  }

  const exp = Math.floor(Date.now() / 1000) + Math.floor(ttlSeconds);
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const payload = Buffer.from(
    JSON.stringify({
      sub: subject,
      exp,
    }),
  ).toString('base64url');

  const signingInput = `${header}.${payload}`;
  const signature = crypto
    .createHmac('sha256', secret)
    .update(signingInput)
    .digest('base64url');

  return `${signingInput}.${signature}`;
}

module.exports = {
  WARPSYNC_MIGRATION_SQL,
  INSERT_OUTBOX_SQL,
  INSERT_SETTLED_REQUEST_SQL,
  SET_REQUEST_ID_SQL,
  SUPPRESS_OUTBOX_SQL,
  upsert,
  patch,
  del,
  writeSyncOutbox,
  TxOutboxCollector,
  setRequestId,
  withRequestId,
  suppressOutbox,
  notifyWakeup,
  revokeSlice,
  signSliceJwt,
  signIdentityJwt,
};
