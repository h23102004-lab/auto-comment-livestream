import crypto from 'crypto';

const clone = v => v === undefined ? undefined : JSON.parse(JSON.stringify(v));
const canonical = v => JSON.stringify(sortValue(v));
function sortValue(v) {
  if (Array.isArray(v)) return v.map(sortValue);
  if (v && typeof v === 'object') {
    return Object.fromEntries(Object.keys(v).sort().filter(k => v[k] !== undefined)
      .map(k => [k, sortValue(v[k])]));
  }
  return v;
}
const entityKey = (table, id) => `${table}\u0000${id}`;

export const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS app_meta (
  key text PRIMARY KEY,
  value jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS accounts (
  email text PRIMARY KEY,
  role text NOT NULL DEFAULT 'user',
  password_hash text,
  sessions_revoked_before bigint NOT NULL DEFAULT 0,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS revoked_sessions (
  jti text PRIMARY KEY,
  expires_at bigint NOT NULL,
  version bigint NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS login_attempts (
  attempt_key text PRIMARY KEY,
  count integer NOT NULL DEFAULT 0,
  window_start bigint NOT NULL DEFAULT 0,
  locked_until bigint NOT NULL DEFAULT 0,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS streams (
  account_email text NOT NULL REFERENCES accounts(email) ON DELETE CASCADE,
  stream_key text NOT NULL CHECK (stream_key IN ('fb','tiktok')),
  platform text NOT NULL,
  run_state text NOT NULL DEFAULT 'stopped',
  mode text NOT NULL DEFAULT 'dry_run',
  bank_ratio integer NOT NULL DEFAULT 50,
  spacing_min integer NOT NULL DEFAULT 45,
  spacing_max integer NOT NULL DEFAULT 90,
  hourly_limit integer NOT NULL DEFAULT 30,
  gemini_model text,
  gemini_key_encrypted text,
  settings jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (account_email, stream_key)
);
CREATE TABLE IF NOT EXISTS pages (
  id text PRIMARY KEY,
  account_email text NOT NULL,
  stream_key text NOT NULL,
  graph_id text,
  name text NOT NULL DEFAULT '',
  enabled boolean NOT NULL DEFAULT true,
  token_encrypted text,
  ordinal bigint NOT NULL DEFAULT 0,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (account_email, stream_key) REFERENCES streams(account_email, stream_key) ON DELETE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS pages_graph_unique
  ON pages(account_email, stream_key, graph_id)
  WHERE graph_id IS NOT NULL AND graph_id <> '';
CREATE INDEX IF NOT EXISTS pages_stream_enabled_idx ON pages(account_email, stream_key, enabled, ordinal);
CREATE TABLE IF NOT EXISTS bank_comments (
  id text PRIMARY KEY,
  account_email text NOT NULL,
  stream_key text NOT NULL,
  text text NOT NULL,
  enabled boolean NOT NULL DEFAULT true,
  used boolean NOT NULL DEFAULT false,
  ordinal bigint NOT NULL DEFAULT 0,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (account_email, stream_key) REFERENCES streams(account_email, stream_key) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS bank_stream_idx ON bank_comments(account_email, stream_key, enabled, used, ordinal);
CREATE TABLE IF NOT EXISTS queue_items (
  id text PRIMARY KEY,
  account_email text NOT NULL,
  stream_key text NOT NULL,
  page_id text REFERENCES pages(id) ON DELETE SET NULL,
  status text NOT NULL,
  source text,
  scheduled_at bigint NOT NULL DEFAULT 0,
  retry_at bigint NOT NULL DEFAULT 0,
  claim_id text,
  claim_expires_at bigint NOT NULL DEFAULT 0,
  external_id text,
  ordinal bigint NOT NULL DEFAULT 0,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (account_email, stream_key) REFERENCES streams(account_email, stream_key) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS queue_due_idx ON queue_items(account_email, stream_key, status, scheduled_at);
CREATE INDEX IF NOT EXISTS queue_claim_idx ON queue_items(claim_id) WHERE claim_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS transcripts (
  id text PRIMARY KEY,
  account_email text NOT NULL,
  stream_key text NOT NULL,
  source text,
  created_at_ms bigint NOT NULL DEFAULT 0,
  ordinal bigint NOT NULL DEFAULT 0,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  FOREIGN KEY (account_email, stream_key) REFERENCES streams(account_email, stream_key) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS transcripts_stream_idx ON transcripts(account_email, stream_key, ordinal);
CREATE TABLE IF NOT EXISTS logs (
  id text PRIMARY KEY,
  account_email text NOT NULL,
  stream_key text NOT NULL,
  level text,
  created_at_ms bigint NOT NULL DEFAULT 0,
  ordinal bigint NOT NULL DEFAULT 0,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  FOREIGN KEY (account_email, stream_key) REFERENCES streams(account_email, stream_key) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS logs_stream_idx ON logs(account_email, stream_key, ordinal);
CREATE TABLE IF NOT EXISTS rules (
  account_email text NOT NULL,
  stream_key text NOT NULL,
  id text NOT NULL,
  ordinal bigint NOT NULL DEFAULT 0,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  version bigint NOT NULL DEFAULT 1,
  PRIMARY KEY (account_email, stream_key, id),
  FOREIGN KEY (account_email, stream_key) REFERENCES streams(account_email, stream_key) ON DELETE CASCADE
);
CREATE OR REPLACE FUNCTION apply_state_diff(ops jsonb) RETURNS void
LANGUAGE plpgsql AS $fn$
DECLARE
  op jsonb;
  affected integer;
  set_sql text;
  where_sql text;
BEGIN
  FOR op IN SELECT value FROM jsonb_array_elements(ops) LOOP
    IF op->>'op' = 'insert' THEN
      SELECT string_agg(quote_ident(c), ',') INTO set_sql
      FROM jsonb_array_elements_text(op->'columns') AS c;
      EXECUTE format('INSERT INTO %I (%s, version) SELECT %s, 1 FROM jsonb_populate_record(NULL::%I, $1)',
        op->>'table', set_sql, set_sql, op->>'table')
      USING op->'row';
    ELSIF op->>'op' = 'update' THEN
      SELECT string_agg(format('%I = (SELECT %I FROM jsonb_populate_record(NULL::%I, $1))',
        c, c, op->>'table'), ',') INTO set_sql
      FROM jsonb_array_elements_text(op->'setColumns') AS c;
      SELECT string_agg(format('%I = (SELECT %I FROM jsonb_populate_record(NULL::%I, $1))',
        c, c, op->>'table'), ' AND ') INTO where_sql
      FROM jsonb_array_elements_text(op->'pkColumns') AS c;
      EXECUTE format('UPDATE %I SET %s, version = version + 1%s WHERE %s AND version = $2%s',
        op->>'table', set_sql,
        CASE WHEN (op->>'touch')::boolean THEN ', updated_at = now()' ELSE '' END,
        where_sql,
        CASE WHEN (op->>'claim')::boolean THEN ' AND status = ''pending''' ELSE '' END)
      USING op->'row', (op->>'version')::bigint;
    ELSIF op->>'op' = 'delete' THEN
      SELECT string_agg(format('%I = (SELECT %I FROM jsonb_populate_record(NULL::%I, $1))',
        c, c, op->>'table'), ' AND ') INTO where_sql
      FROM jsonb_array_elements_text(op->'pkColumns') AS c;
      EXECUTE format('DELETE FROM %I WHERE %s AND version = $2', op->>'table', where_sql)
      USING op->'row', (op->>'version')::bigint;
    ELSE
      RAISE EXCEPTION 'Unknown state diff op';
    END IF;
    GET DIAGNOSTICS affected = ROW_COUNT;
    IF affected <> 1 THEN
      RAISE EXCEPTION 'STATE_CONFLICT' USING ERRCODE = '40001';
    END IF;
  END LOOP;
END
$fn$;
`;

function streamSettings(stream) {
  const { pages, bank, queue, transcripts, logs, rules, ...settings } = stream || {};
  return clone(settings);
}

export function flattenState(state) {
  const out = new Map();
  const add = (table, id, row) => out.set(entityKey(table, id), { table, id: String(id), row: clone(row) });
  const users = state?.users || {};
  const data = state?.data || {};
  const emails = new Set([...Object.keys(users), ...Object.keys(data)]);
  for (const email of emails) {
    const user = users[email] || {};
    add('accounts', email, {
      email,
      role: user.role || 'user',
      password_hash: user.hash || null,
      sessions_revoked_before: Number(user.sessionsRevokedBefore || 0),
      payload: user,
    });
    for (const streamKey of ['fb', 'tiktok']) {
      const stream = data[email]?.[streamKey];
      if (!stream) continue;
      add('streams', `${email}\u0001${streamKey}`, {
        account_email: email,
        stream_key: streamKey,
        platform: stream.platform || (streamKey === 'fb' ? 'facebook' : 'tiktok'),
        run_state: stream.runState || 'stopped',
        mode: stream.mode || 'dry_run',
        bank_ratio: Number(stream.bankRatio ?? 50),
        spacing_min: Number(stream.spacingMin ?? 45),
        spacing_max: Number(stream.spacingMax ?? 90),
        hourly_limit: Number(stream.hourlyLimit ?? 30),
        gemini_model: stream.geminiModel || null,
        gemini_key_encrypted: stream.geminiApiKey || null,
        settings: streamSettings(stream),
      });
      (stream.pages || []).forEach((page, ordinal) => add('pages', page.id, {
        id: page.id, account_email: email, stream_key: streamKey,
        graph_id: page.graphId || null, name: page.name || '', enabled: page.enabled !== false,
        token_encrypted: page.token || null, ordinal, payload: page,
      }));
      (stream.bank || []).forEach((item, ordinal) => add('bank_comments', item.id, {
        id: item.id, account_email: email, stream_key: streamKey, text: item.text || '',
        enabled: item.enabled !== false, used: !!item.used, ordinal, payload: item,
      }));
      (stream.queue || []).forEach((item, ordinal) => add('queue_items', item.id, {
        id: item.id, account_email: email, stream_key: streamKey,
        page_id: item.pageId || null, status: item.status || 'pending', source: item.source || null,
        scheduled_at: Number(item.scheduledAt || 0), retry_at: Number(item.retryAt || 0),
        claim_id: item.claimId || null, claim_expires_at: Number(item.claimExpiresAt || 0),
        external_id: item.externalId || null, ordinal, payload: item,
      }));
      (stream.transcripts || []).forEach((item, ordinal) => add('transcripts', item.id, {
        id: item.id, account_email: email, stream_key: streamKey, source: item.source || null,
        created_at_ms: Number(item.at || 0), ordinal, payload: item,
      }));
      (stream.logs || []).forEach((item, ordinal) => add('logs', item.id, {
        id: item.id, account_email: email, stream_key: streamKey, level: item.level || null,
        created_at_ms: Number(item.at || 0), ordinal, payload: item,
      }));
      (stream.rules || []).forEach((item, ordinal) => add('rules', `${email}\u0001${streamKey}\u0001${item.id}`, {
        account_email: email, stream_key: streamKey, id: item.id, ordinal, payload: item,
      }));
    }
  }
  for (const [jti, expiresAt] of Object.entries(state?.revokedSessions || {})) {
    add('revoked_sessions', jti, { jti, expires_at: Number(expiresAt || 0) });
  }
  if (state?.coordination && typeof state.coordination === 'object') {
    add('app_meta', 'coordination', { key: 'coordination', value: state.coordination });
  }
  if (state?.adminOtp && typeof state.adminOtp === 'object') {
    add('app_meta', 'admin_otp', { key: 'admin_otp', value: state.adminOtp });
  }
  if (state?.passwordResetOtp && typeof state.passwordResetOtp === 'object') {
    add('app_meta', 'password_reset_otp', { key: 'password_reset_otp', value: state.passwordResetOtp });
  }
  if (Array.isArray(state?.adminAudit)) {
    add('app_meta', 'admin_audit', { key: 'admin_audit', value: state.adminAudit });
  }
  if (Array.isArray(state?.adminVersions)) {
    add('app_meta', 'admin_versions', { key: 'admin_versions', value: state.adminVersions });
  }
  for (const [key, value] of Object.entries(state?.loginAttempts || {})) {
    add('login_attempts', key, {
      attempt_key: key, count: Number(value?.count || 0),
      window_start: Number(value?.windowStart || 0), locked_until: Number(value?.lockedUntil || 0),
      payload: value || {},
    });
  }
  return out;
}

export function stateCounts(state) {
  const counts = { accounts: 0, streams: 0, pages: 0, bank: 0, queue: 0, pending: 0,
    transcripts: 0, logs: 0, rules: 0, geminiConfiguredStreams: 0, coordinationLeases: 0 };
  counts.coordinationLeases = Object.keys(state?.coordination?.leases || {}).length;
  counts.accounts = new Set([...Object.keys(state?.users || {}), ...Object.keys(state?.data || {})]).size;
  for (const workspace of Object.values(state?.data || {})) {
    for (const stream of Object.values(workspace || {})) {
      if (!stream) continue;
      counts.streams++;
      counts.pages += stream.pages?.length || 0;
      counts.bank += stream.bank?.length || 0;
      counts.queue += stream.queue?.length || 0;
      counts.pending += (stream.queue || []).filter(q => q.status === 'pending').length;
      counts.transcripts += stream.transcripts?.length || 0;
      counts.logs += stream.logs?.length || 0;
      counts.rules += stream.rules?.length || 0;
      if (stream.geminiApiKey) counts.geminiConfiguredStreams++;
    }
  }
  return counts;
}

const TABLE_COLUMNS = {
  app_meta: ['key','value'],
  accounts: ['email','role','password_hash','sessions_revoked_before','payload'],
  revoked_sessions: ['jti','expires_at'],
  login_attempts: ['attempt_key','count','window_start','locked_until','payload'],
  streams: ['account_email','stream_key','platform','run_state','mode','bank_ratio','spacing_min','spacing_max','hourly_limit','gemini_model','gemini_key_encrypted','settings'],
  pages: ['id','account_email','stream_key','graph_id','name','enabled','token_encrypted','ordinal','payload'],
  bank_comments: ['id','account_email','stream_key','text','enabled','used','ordinal','payload'],
  queue_items: ['id','account_email','stream_key','page_id','status','source','scheduled_at','retry_at','claim_id','claim_expires_at','external_id','ordinal','payload'],
  transcripts: ['id','account_email','stream_key','source','created_at_ms','ordinal','payload'],
  logs: ['id','account_email','stream_key','level','created_at_ms','ordinal','payload'],
  rules: ['account_email','stream_key','id','ordinal','payload'],
};
const TABLE_PK = {
  app_meta: ['key'],
  accounts: ['email'], revoked_sessions: ['jti'], login_attempts: ['attempt_key'],
  streams: ['account_email','stream_key'], pages: ['id'], bank_comments: ['id'],
  queue_items: ['id'], transcripts: ['id'], logs: ['id'], rules: ['account_email','stream_key','id'],
};
const INSERT_ORDER = ['app_meta','accounts','streams','pages','bank_comments','queue_items','transcripts','logs','rules','revoked_sessions','login_attempts'];
const DELETE_ORDER = [...INSERT_ORDER].reverse();

function conflictError(message = 'Database row đã thay đổi bởi tiến trình khác') {
  const error = Error(message);
  error.code = 'STATE_CONFLICT';
  return error;
}

async function insertEntity(client, entity) {
  const columns = TABLE_COLUMNS[entity.table];
  const values = columns.map(column => {
    const value = entity.row[column];
    return value && typeof value === 'object' ? JSON.stringify(value) : value;
  });
  const placeholders = columns.map((_, i) => `$${i + 1}`).join(',');
  try {
    await client.query(
      `INSERT INTO ${entity.table} (${columns.join(',')}, version) VALUES (${placeholders}, 1)`, values);
  } catch (error) {
    if (error?.code === '23505') throw conflictError();
    throw error;
  }
  return 1;
}

async function updateEntity(client, entity, baseline) {
  const columns = TABLE_COLUMNS[entity.table];
  const pk = TABLE_PK[entity.table];
  const setColumns = columns.filter(column => !pk.includes(column));
  const values = setColumns.map(column => {
    const value = entity.row[column];
    return value && typeof value === 'object' ? JSON.stringify(value) : value;
  });
  const sets = setColumns.map((column, i) => `${column}=$${i + 1}`);
  sets.push('version=version+1');
  if (['app_meta','accounts','streams','pages','bank_comments','queue_items'].includes(entity.table)) {
    sets.push('updated_at=now()');
  }
  const where = pk.map((column, i) => `${column}=$${values.length + i + 1}`);
  const params = [...values, ...pk.map(column => entity.row[column]), baseline.version];
  let sql = `UPDATE ${entity.table} SET ${sets.join(',')} WHERE ${where.join(' AND ')} AND version=$${params.length}`;
  // Claim là chuyển trạng thái có điều kiện: chỉ writer nhìn thấy pending mới thắng.
  if (entity.table === 'queue_items' && baseline.row.status === 'pending'
      && entity.row.status === 'dispatching') {
    sql += ` AND status='pending'`;
  }
  const result = await client.query(sql, params);
  if (result.rowCount !== 1) throw conflictError();
  return baseline.version + 1;
}

async function deleteEntity(client, entity, baseline) {
  const pk = TABLE_PK[entity.table];
  const where = pk.map((column, i) => `${column}=$${i + 1}`);
  const params = [...pk.map(column => entity.row[column]), baseline.version];
  const result = await client.query(
    `DELETE FROM ${entity.table} WHERE ${where.join(' AND ')} AND version=$${params.length}`, params);
  if (result.rowCount !== 1) throw conflictError();
}

export async function saveDiff(client, baseline, current) {
  const nextVersions = new Map();
  for (const [key, entity] of baseline) {
    if (!current.has(key)) nextVersions.set(key, entity.version);
  }
  // Xóa con trước cha, thêm/cập nhật cha trước con để khóa ngoại luôn hợp lệ.
  for (const table of DELETE_ORDER) {
    for (const [key, entity] of baseline) {
      if (entity.table === table && !current.has(key)) {
        await deleteEntity(client, entity, entity);
        nextVersions.delete(key);
      }
    }
  }
  for (const table of INSERT_ORDER) {
    for (const [key, entity] of current) {
      if (entity.table !== table) continue;
      const before = baseline.get(key);
      if (!before) {
        nextVersions.set(key, await insertEntity(client, entity));
      } else if (canonical(before.row) !== canonical(entity.row)) {
        nextVersions.set(key, await updateEntity(client, entity, before));
      } else {
        nextVersions.set(key, before.version);
      }
    }
  }
  return nextVersions;
}

export function buildDiffOperations(baseline, current) {
  const operations = [];
  const versions = new Map();
  for (const table of DELETE_ORDER) {
    for (const [key, entity] of baseline) {
      if (entity.table === table && !current.has(key)) {
        operations.push({ op: 'delete', table, row: entity.row,
          pkColumns: TABLE_PK[table], version: entity.version });
      }
    }
  }
  for (const table of INSERT_ORDER) {
    for (const [key, entity] of current) {
      if (entity.table !== table) continue;
      const before = baseline.get(key);
      if (!before) {
        operations.push({ op: 'insert', table, row: entity.row, columns: TABLE_COLUMNS[table] });
        versions.set(key, 1);
      } else if (canonical(before.row) !== canonical(entity.row)) {
        operations.push({
          op: 'update', table, row: entity.row,
          setColumns: TABLE_COLUMNS[table].filter(column => !TABLE_PK[table].includes(column)),
          pkColumns: TABLE_PK[table], version: before.version,
          touch: ['app_meta','accounts','streams','pages','bank_comments','queue_items'].includes(table),
          claim: table === 'queue_items' && before.row.status === 'pending'
            && entity.row.status === 'dispatching',
        });
        versions.set(key, before.version + 1);
      } else {
        versions.set(key, before.version);
      }
    }
  }
  return { operations, versions };
}

function rowsToState(rows) {
  const state = { users: {}, data: {}, revokedSessions: {}, loginAttempts: {}, adminOtp: {}, passwordResetOtp: {}, adminAudit: [], adminVersions: [], coordination: { leases: {}, transcripts: {}, revision: 0 } };
  const versions = new Map();
  const remember = (table, id, row, version) => {
    versions.set(entityKey(table, id), { table, id: String(id), row: clone(row), version: Number(version) });
  };
  for (const row of rows.app_meta || []) {
    if (row.key === 'coordination' && row.value && typeof row.value === 'object') {
      state.coordination = clone(row.value);
      remember('app_meta', row.key, { key: row.key, value: row.value || {} }, row.version);
    }
    if (row.key === 'admin_otp' && row.value && typeof row.value === 'object') {
      state.adminOtp = clone(row.value);
      remember('app_meta', row.key, { key: row.key, value: row.value || {} }, row.version);
    }
    if (row.key === 'password_reset_otp' && row.value && typeof row.value === 'object') {
      state.passwordResetOtp = clone(row.value);
      remember('app_meta', row.key, { key: row.key, value: row.value || {} }, row.version);
    }
    if (row.key === 'admin_audit' && Array.isArray(row.value)) {
      state.adminAudit = clone(row.value);
      remember('app_meta', row.key, { key: row.key, value: row.value || [] }, row.version);
    }
    if (row.key === 'admin_versions' && Array.isArray(row.value)) {
      state.adminVersions = clone(row.value);
      remember('app_meta', row.key, { key: row.key, value: row.value || [] }, row.version);
    } // app_meta khác (blob_migration) không đưa vào baseline để saveDiff không xoá
  }
  for (const row of rows.accounts) {
    const user = clone(row.payload || {});
    if (row.password_hash) user.hash = row.password_hash;
    if (Number(row.sessions_revoked_before)) user.sessionsRevokedBefore = Number(row.sessions_revoked_before);
    if (Object.keys(user).length) state.users[row.email] = user;
    state.data[row.email] ||= {};
    remember('accounts', row.email, {
      email: row.email, role: row.role, password_hash: row.password_hash,
      sessions_revoked_before: Number(row.sessions_revoked_before || 0), payload: row.payload || {},
    }, row.version);
  }
  const streamByKey = new Map();
  for (const row of rows.streams) {
    const stream = {
      ...(clone(row.settings || {})),
      platform: row.platform, runState: row.run_state, mode: row.mode,
      bankRatio: Number(row.bank_ratio), spacingMin: Number(row.spacing_min),
      spacingMax: Number(row.spacing_max), hourlyLimit: Number(row.hourly_limit),
      geminiModel: row.gemini_model || undefined,
      geminiApiKey: row.gemini_key_encrypted || '',
      pages: [], bank: [], queue: [], transcripts: [], logs: [], rules: [],
    };
    state.data[row.account_email] ||= {};
    state.data[row.account_email][row.stream_key] = stream;
    streamByKey.set(`${row.account_email}\u0001${row.stream_key}`, stream);
    remember('streams', `${row.account_email}\u0001${row.stream_key}`, {
      account_email: row.account_email, stream_key: row.stream_key, platform: row.platform,
      run_state: row.run_state, mode: row.mode, bank_ratio: Number(row.bank_ratio),
      spacing_min: Number(row.spacing_min), spacing_max: Number(row.spacing_max),
      hourly_limit: Number(row.hourly_limit), gemini_model: row.gemini_model,
      gemini_key_encrypted: row.gemini_key_encrypted, settings: row.settings || {},
    }, row.version);
  }
  const attach = (table, rowsForTable, field, makeRow) => {
    for (const row of [...rowsForTable].sort((a, b) => Number(a.ordinal) - Number(b.ordinal))) {
      const stream = streamByKey.get(`${row.account_email}\u0001${row.stream_key}`);
      if (stream) stream[field].push(clone(row.payload || {}));
      remember(table, table === 'rules'
        ? `${row.account_email}\u0001${row.stream_key}\u0001${row.id}` : row.id,
      makeRow(row), row.version);
    }
  };
  attach('pages', rows.pages, 'pages', row => ({
    id: row.id, account_email: row.account_email, stream_key: row.stream_key,
    graph_id: row.graph_id, name: row.name, enabled: row.enabled,
    token_encrypted: row.token_encrypted, ordinal: Number(row.ordinal), payload: row.payload || {},
  }));
  attach('bank_comments', rows.bank_comments, 'bank', row => ({
    id: row.id, account_email: row.account_email, stream_key: row.stream_key, text: row.text,
    enabled: row.enabled, used: row.used, ordinal: Number(row.ordinal), payload: row.payload || {},
  }));
  attach('queue_items', rows.queue_items, 'queue', row => ({
    id: row.id, account_email: row.account_email, stream_key: row.stream_key,
    page_id: row.page_id, status: row.status, source: row.source,
    scheduled_at: Number(row.scheduled_at), retry_at: Number(row.retry_at),
    claim_id: row.claim_id, claim_expires_at: Number(row.claim_expires_at),
    external_id: row.external_id, ordinal: Number(row.ordinal), payload: row.payload || {},
  }));
  attach('transcripts', rows.transcripts, 'transcripts', row => ({
    id: row.id, account_email: row.account_email, stream_key: row.stream_key, source: row.source,
    created_at_ms: Number(row.created_at_ms), ordinal: Number(row.ordinal), payload: row.payload || {},
  }));
  attach('logs', rows.logs, 'logs', row => ({
    id: row.id, account_email: row.account_email, stream_key: row.stream_key, level: row.level,
    created_at_ms: Number(row.created_at_ms), ordinal: Number(row.ordinal), payload: row.payload || {},
  }));
  attach('rules', rows.rules, 'rules', row => ({
    account_email: row.account_email, stream_key: row.stream_key, id: row.id,
    ordinal: Number(row.ordinal), payload: row.payload || {},
  }));
  for (const row of rows.revoked_sessions) {
    state.revokedSessions[row.jti] = Number(row.expires_at);
    remember('revoked_sessions', row.jti, { jti: row.jti, expires_at: Number(row.expires_at) }, row.version);
  }
  for (const row of rows.login_attempts) {
    state.loginAttempts[row.attempt_key] = clone(row.payload || {
      count: Number(row.count), windowStart: Number(row.window_start), lockedUntil: Number(row.locked_until),
    });
    remember('login_attempts', row.attempt_key, {
      attempt_key: row.attempt_key, count: Number(row.count),
      window_start: Number(row.window_start), locked_until: Number(row.locked_until),
      payload: row.payload || {},
    }, row.version);
  }
  return { state, versions };
}

let sqlPromise = null;
let schemaPromise = null;
const baselines = new WeakMap();

async function getSql() {
  if (!sqlPromise) {
    sqlPromise = (async () => {
      const { neon, neonConfig } = await import('@neondatabase/serverless');
      if (globalThis.__neonFetch) neonConfig.fetchFunction = globalThis.__neonFetch;
      return neon(process.env.DATABASE_URL);
    })();
  }
  return sqlPromise;
}

function splitSql(sqlText) {
  const statements = [];
  let current = '';
  let dollarTag = null;
  for (let i = 0; i < sqlText.length; i++) {
    if (!dollarTag) {
      const match = sqlText.slice(i).match(/^\$[A-Za-z_][A-Za-z0-9_]*\$|^\$\$/);
      if (match) {
        dollarTag = match[0];
        current += dollarTag;
        i += dollarTag.length - 1;
        continue;
      }
      if (sqlText[i] === ';') {
        if (current.trim()) statements.push(current.trim());
        current = '';
        continue;
      }
    } else if (sqlText.startsWith(dollarTag, i)) {
      current += dollarTag;
      i += dollarTag.length - 1;
      dollarTag = null;
      continue;
    }
    current += sqlText[i];
  }
  if (current.trim()) statements.push(current.trim());
  return statements;
}

async function ensureSchema(sql) {
  if (!schemaPromise) {
    schemaPromise = (async () => {
      for (const statement of splitSql(SCHEMA_SQL)) await sql.query(statement);
    })().catch(error => {
      schemaPromise = null;
      throw error;
    });
  }
  return schemaPromise;
}

async function readRows(sql) {
  const tables = Object.keys(TABLE_COLUMNS);
  const select = tables.map(table =>
    `(SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]'::jsonb) FROM ${table} x) AS ${table}`).join(', ');
  const rows = await sql.query(`SELECT ${select}`);
  return rows[0];
}

async function applyOperations(sql, operations) {
  if (!operations.length) return;
  try {
    await sql.query('SELECT apply_state_diff($1::jsonb)', [JSON.stringify(operations)]);
  } catch (error) {
    if (error?.code === '23505' || error?.code === '40001' || error?.code === '40P01'
        || /STATE_CONFLICT|duplicate key/i.test(String(error?.message || error))) {
      throw conflictError();
    }
    throw error;
  }
}

export async function loadPostgresState({ loadBlobState, backupBlobState } = {}) {
  const sql = await getSql();
  await ensureSchema(sql);
  let rows = await readRows(sql);
  const hasData = rows.accounts.length || rows.streams.length;
  if (!hasData && loadBlobState) {
    const blobState = await loadBlobState();
    if (blobState && (Object.keys(blobState.users || {}).length || Object.keys(blobState.data || {}).length)) {
      if (backupBlobState) await backupBlobState(blobState);
      const { operations } = buildDiffOperations(new Map(), flattenState(blobState));
      try {
        await applyOperations(sql, operations);
      } catch (error) {
        // Hai request đầu tiên cùng migration: một thắng, request còn lại đọc DB.
        if (error?.code !== 'STATE_CONFLICT') throw error;
      }
      const counts = stateCounts(blobState);
      await sql.query(
        `INSERT INTO app_meta(key,value) VALUES('blob_migration',$1::jsonb)
         ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, version=app_meta.version+1, updated_at=now()`,
        [JSON.stringify({ migratedAt: new Date().toISOString(), counts })]);
      rows = await readRows(sql);
    }
  }
  const { state, versions } = rowsToState(rows);
  baselines.set(state, versions);
  return state;
}

export async function savePostgresState(state) {
  const sql = await getSql();
  await ensureSchema(sql);
  const baseline = baselines.get(state) || new Map();
  const current = flattenState(state);
  const { operations, versions } = buildDiffOperations(baseline, current);
  // apply_state_diff chạy trong một transaction Postgres duy nhất: mọi row
  // update/delete đều có điều kiện version, claim queue còn bắt status pending.
  await applyOperations(sql, operations);
  const nextBaseline = new Map();
  for (const [key, entity] of current) {
    nextBaseline.set(key, { ...entity, version: versions.get(key) || 1 });
  }
  baselines.set(state, nextBaseline);
  return { ok: true, store: 'postgres' };
}

export const _dbTest = { flattenState, rowsToState, saveDiff, buildDiffOperations, canonical, stateCounts };
export const databaseConfigured = () => !!process.env.DATABASE_URL && process.env.STATE_STORE !== 'blob';
export const migrationId = () => crypto.randomUUID();
