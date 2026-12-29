'use strict';

const crypto = require('node:crypto');

/**
 * Exact DDL statements for the WarpSync Postgres outbox and retention metadata tables.
 * Matches `crates/warpsync-postgres/src/schema.rs` (`MIGRATION_SQL`).
 */
const WARPSYNC_MIGRATION_SQL = `
CREATE SEQUENCE IF NOT EXISTS sync_outbox_write_seq;

CREATE TABLE IF NOT EXISTS sync_outbox (
    xid BIGINT NOT NULL,
    slice TEXT NOT NULL,
    write_seq BIGINT NOT NULL DEFAULT nextval('sync_outbox_write_seq'),
    published_seq BIGINT,
    ops JSONB NOT NULL,
    request_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (xid, slice)
);

ALTER TABLE sync_outbox
    ADD COLUMN IF NOT EXISTS write_seq BIGINT NOT NULL DEFAULT nextval('sync_outbox_write_seq');

ALTER TABLE sync_outbox
    ADD COLUMN IF NOT EXISTS published_seq BIGINT;

DROP INDEX IF EXISTS idx_sync_outbox_slice_xid;

CREATE INDEX IF NOT EXISTS idx_sync_outbox_published_seq
    ON sync_outbox (published_seq)
    WHERE published_seq IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sync_outbox_slice_published_seq
    ON sync_outbox (slice, published_seq)
    WHERE published_seq IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sync_outbox_unpublished_xid
    ON sync_outbox (xid)
    WHERE published_seq IS NULL;

CREATE TABLE IF NOT EXISTS sync_outbox_meta (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    retention_floor BIGINT NOT NULL DEFAULT 0,
    last_published_seq BIGINT NOT NULL DEFAULT 0
);

ALTER TABLE sync_outbox_meta
    ADD COLUMN IF NOT EXISTS last_published_seq BIGINT NOT NULL DEFAULT 0;

INSERT INTO sync_outbox_meta (id, retention_floor, last_published_seq)
VALUES (1, 0, 0)
ON CONFLICT (id) DO NOTHING;

DO $$
DECLARE
    v_floor BIGINT;
    v_last BIGINT;
    v_max_xid BIGINT;
BEGIN
    SELECT retention_floor, last_published_seq
    INTO v_floor, v_last
    FROM sync_outbox_meta
    WHERE id = 1
    FOR UPDATE;

    IF v_last = 0 THEN
        SELECT COALESCE(MAX(xid), 0) INTO v_max_xid
        FROM sync_outbox
        WHERE published_seq IS NULL;

        IF v_floor > 0 OR v_max_xid > 0 THEN
            UPDATE sync_outbox
            SET published_seq = xid
            WHERE published_seq IS NULL;

            UPDATE sync_outbox_meta
            SET last_published_seq = GREATEST(v_floor, v_max_xid)
            WHERE id = 1;
        END IF;
    END IF;
END $$;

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

CREATE OR REPLACE FUNCTION warpsync_publish_outbox()
RETURNS BIGINT
LANGUAGE plpgsql
AS $warpsync_pub$
DECLARE
    v_last BIGINT;
    v_next BIGINT;
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM sync_outbox
        WHERE published_seq IS NULL
    ) THEN
        RETURN COALESCE((SELECT last_published_seq FROM sync_outbox_meta WHERE id = 1), 0);
    END IF;

    SELECT last_published_seq
    INTO v_last
    FROM sync_outbox_meta
    WHERE id = 1
    FOR UPDATE;

    WITH batch AS (
        SELECT
            xid,
            v_last + ROW_NUMBER() OVER (ORDER BY MAX(write_seq) ASC, xid ASC) AS pseq
        FROM sync_outbox
        WHERE published_seq IS NULL
        GROUP BY xid
    ),
    upd AS (
        UPDATE sync_outbox o
        SET published_seq = b.pseq
        FROM batch b
        WHERE o.xid = b.xid
          AND o.published_seq IS NULL
        RETURNING b.pseq
    )
    SELECT COALESCE(MAX(pseq), v_last) INTO v_next FROM upd;

    IF v_next > v_last THEN
        UPDATE sync_outbox_meta
        SET last_published_seq = v_next
        WHERE id = 1;
    END IF;

    RETURN v_next;
END;
$warpsync_pub$;

CREATE OR REPLACE FUNCTION warpsync_read_changes(
    p_slice TEXT,
    p_after BIGINT,
    p_limit BIGINT
)
RETURNS TABLE (
    retention_floor BIGINT,
    last_published_seq BIGINT,
    published_seq BIGINT,
    xid BIGINT,
    slice TEXT,
    ops JSONB,
    request_id TEXT
)
LANGUAGE plpgsql
AS $warpsync_rc$
DECLARE
    v_last BIGINT;
BEGIN
    v_last := warpsync_publish_outbox();

    IF p_after >= v_last OR p_limit <= 0 THEN
        RETURN QUERY
        SELECT
            COALESCE(m.retention_floor, 0),
            COALESCE(m.last_published_seq, 0),
            NULL::BIGINT,
            NULL::BIGINT,
            NULL::TEXT,
            NULL::JSONB,
            NULL::TEXT
        FROM sync_outbox_meta m
        WHERE m.id = 1;
        RETURN;
    END IF;

    RETURN QUERY
    WITH meta AS (
        SELECT
            COALESCE(m.retention_floor, 0) AS retention_floor,
            COALESCE(m.last_published_seq, 0) AS last_published_seq
        FROM sync_outbox_meta m
        WHERE m.id = 1
    ),
    matched AS (
        SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
        FROM sync_outbox o
        CROSS JOIN meta m
        WHERE p_after >= m.retention_floor
          AND o.slice = p_slice
          AND o.published_seq IS NOT NULL
          AND o.published_seq > p_after
        ORDER BY o.published_seq ASC
        LIMIT p_limit
    )
    SELECT
        m.retention_floor,
        m.last_published_seq,
        matched.published_seq,
        matched.xid,
        matched.slice,
        matched.ops,
        matched.request_id
    FROM meta m
    LEFT JOIN matched ON TRUE
    ORDER BY matched.published_seq ASC NULLS LAST;
END;
$warpsync_rc$;

CREATE OR REPLACE FUNCTION warpsync_tail_committed(
    p_after BIGINT,
    p_limit BIGINT
)
RETURNS TABLE (
    retention_floor BIGINT,
    last_published_seq BIGINT,
    published_seq BIGINT,
    xid BIGINT,
    slice TEXT,
    ops JSONB,
    request_id TEXT
)
LANGUAGE plpgsql
AS $warpsync_tc$
DECLARE
    v_floor BIGINT;
    v_last BIGINT;
    v_has_unpublished BOOLEAN;
BEGIN
    SELECT EXISTS (
        SELECT 1 FROM sync_outbox o WHERE o.published_seq IS NULL
    ) INTO v_has_unpublished;

    IF v_has_unpublished THEN
        SELECT COALESCE(m.retention_floor, 0), COALESCE(m.last_published_seq, 0)
        INTO v_floor, v_last
        FROM sync_outbox_meta m
        WHERE m.id = 1
        FOR UPDATE;

        IF p_limit > 0 AND p_after = v_last AND p_after >= v_floor THEN
            RETURN QUERY
            WITH batch AS (
                SELECT
                    o.xid,
                    v_last + ROW_NUMBER() OVER (ORDER BY MAX(o.write_seq) ASC, o.xid ASC) AS pseq
                FROM sync_outbox o
                WHERE o.published_seq IS NULL
                GROUP BY o.xid
                ORDER BY MAX(o.write_seq) ASC, o.xid ASC
                LIMIT p_limit
            ),
            upd AS (
                UPDATE sync_outbox o
                SET published_seq = b.pseq
                FROM batch b
                WHERE o.xid = b.xid
                  AND o.published_seq IS NULL
                RETURNING o.published_seq, o.xid, o.slice, o.ops, o.request_id
            ),
            max_p AS (
                SELECT COALESCE(MAX(u.published_seq), v_last) AS next_last FROM upd u
            ),
            meta_upd AS (
                UPDATE sync_outbox_meta m
                SET last_published_seq = mp.next_last
                FROM max_p mp
                WHERE m.id = 1 AND mp.next_last > v_last
            )
            SELECT
                v_floor,
                mp.next_last,
                u.published_seq,
                u.xid,
                u.slice,
                u.ops,
                u.request_id
            FROM max_p mp
            LEFT JOIN upd u ON TRUE
            ORDER BY u.published_seq ASC NULLS LAST, u.slice ASC NULLS LAST;
            RETURN;
        END IF;

        v_last := warpsync_publish_outbox();
    ELSE
        SELECT COALESCE(m.retention_floor, 0), COALESCE(m.last_published_seq, 0)
        INTO v_floor, v_last
        FROM sync_outbox_meta m
        WHERE m.id = 1;
    END IF;

    IF p_after >= v_last OR p_limit <= 0 THEN
        RETURN QUERY
        SELECT
            v_floor,
            v_last,
            NULL::BIGINT,
            NULL::BIGINT,
            NULL::TEXT,
            NULL::JSONB,
            NULL::TEXT;
        RETURN;
    END IF;

    IF (v_last - p_after) <= p_limit THEN
        RETURN QUERY
        WITH meta AS (
            SELECT
                COALESCE(m.retention_floor, 0) AS retention_floor,
                LEAST(COALESCE(m.last_published_seq, 0), v_last) AS last_published_seq
            FROM sync_outbox_meta m
            WHERE m.id = 1
        ),
        matched AS (
            SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
            FROM sync_outbox o
            CROSS JOIN meta m
            WHERE p_after >= m.retention_floor
              AND o.published_seq IS NOT NULL
              AND o.published_seq > p_after
              AND o.published_seq <= v_last
            ORDER BY o.published_seq ASC, o.slice ASC
        )
        SELECT
            m.retention_floor,
            m.last_published_seq,
            matched.published_seq,
            matched.xid,
            matched.slice,
            matched.ops,
            matched.request_id
        FROM meta m
        LEFT JOIN matched ON TRUE
        ORDER BY matched.published_seq ASC NULLS LAST, matched.slice ASC NULLS LAST;
    ELSE
        RETURN QUERY
        WITH meta AS (
            SELECT
                COALESCE(m.retention_floor, 0) AS retention_floor,
                COALESCE(m.last_published_seq, 0) AS last_published_seq
            FROM sync_outbox_meta m
            WHERE m.id = 1
        ),
        page_seqs AS (
            SELECT DISTINCT o.published_seq
            FROM sync_outbox o
            CROSS JOIN meta m
            WHERE p_after >= m.retention_floor
              AND o.published_seq IS NOT NULL
              AND o.published_seq > p_after
            ORDER BY o.published_seq ASC
            LIMIT p_limit
        ),
        matched AS (
            SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
            FROM sync_outbox o
            INNER JOIN page_seqs p ON o.published_seq = p.published_seq
        )
        SELECT
            m.retention_floor,
            m.last_published_seq,
            matched.published_seq,
            matched.xid,
            matched.slice,
            matched.ops,
            matched.request_id
        FROM meta m
        LEFT JOIN matched ON TRUE
        ORDER BY matched.published_seq ASC NULLS LAST, matched.slice ASC NULLS LAST;
    END IF;
END;
$warpsync_tc$;
`;

const INSERT_OUTBOX_SQL = `
INSERT INTO sync_outbox (xid, slice, write_seq, ops, request_id)
VALUES (pg_current_xact_id()::text::bigint, $1, nextval('sync_outbox_write_seq'), $2::jsonb, $3)
ON CONFLICT (xid, slice) DO UPDATE
SET ops = sync_outbox.ops || EXCLUDED.ops,
    write_seq = nextval('sync_outbox_write_seq'),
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
  const { slice, clientId, subject } = options;
  if (typeof slice !== 'string' || slice.trim().length === 0) {
    throw new TypeError('revokeSlice: slice must be a non-empty string');
  }
  const hasClientId = clientId !== undefined && clientId !== null;
  if (hasClientId && (typeof clientId !== 'string' || clientId.trim().length === 0)) {
    throw new TypeError('revokeSlice: clientId must be a non-empty string');
  }
  const hasSubject = subject !== undefined && subject !== null;
  if (hasSubject && (typeof subject !== 'string' || subject.trim().length === 0)) {
    throw new TypeError('revokeSlice: subject must be a non-empty string');
  }
  if (hasClientId && hasSubject) {
    throw new TypeError('revokeSlice: clientId and subject cannot both be set');
  }
  const payload = { slice };
  if (hasClientId) {
    payload.client_id = clientId;
  } else if (hasSubject) {
    payload.subject = subject;
  }
  return postInternal(serverUrl, '/internal/revoke', payload, internalSecret);
}

async function revokeSubject(serverUrl, subject, internalSecret) {
  if (typeof subject !== 'string' || subject.trim().length === 0) {
    throw new TypeError('revokeSubject: subject must be a non-empty string');
  }
  return postInternal(serverUrl, '/internal/revoke', { subject }, internalSecret);
}

async function disconnectClient(serverUrl, clientId, internalSecret) {
  if (typeof clientId !== 'string' || clientId.trim().length === 0) {
    throw new TypeError('disconnectClient: clientId must be a non-empty string');
  }
  return postInternal(serverUrl, '/internal/revoke', { client_id: clientId }, internalSecret);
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
  revokeSubject,
  disconnectClient,
  signSliceJwt,
  signIdentityJwt,
};
