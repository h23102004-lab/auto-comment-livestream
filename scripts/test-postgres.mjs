// Integration test Postgres thật trong database trống, tự xóa sau khi chạy.
// Cần DATABASE_URL trong env. Không in connection string/secret.
import assert from 'node:assert/strict';

if (!process.env.DATABASE_URL) throw new Error('Thiếu DATABASE_URL');
const { neon, neonConfig } = await import('@neondatabase/serverless');
try {
  const { EnvHttpProxyAgent, fetch: proxyFetch } = await import('undici');
  const agent = new EnvHttpProxyAgent();
  globalThis.__neonFetch = (url, options) => proxyFetch(url, { ...options, dispatcher: agent });
  neonConfig.fetchFunction = globalThis.__neonFetch;
} catch { /* môi trường không proxy dùng fetch mặc định */ }
const admin = neon(process.env.DATABASE_URL);
const existing = await admin.query("SELECT to_regclass('public.accounts') AS accounts");
if (existing[0]?.accounts) {
  const counts = await admin.query('SELECT count(*)::int AS n FROM accounts');
  if (counts[0].n > 0) throw new Error('Database đã có dữ liệu, không chạy integration test phá dữ liệu');
}

try {
  const { loadPostgresState, savePostgresState, _dbTest } = await import('../api/db.js');
  const stream = {
    platform: 'facebook', runState: 'stopped', mode: 'eaa_live', bankRatio: 0,
    spacingMin: 45, spacingMax: 90, hourlyLimit: 30,
    geminiApiKey: 'enc:v1:test-key', geminiModel: 'gemini-3.5-flash-lite',
    pages: [{ id: 'p1', name: 'Page 1', graphId: '111', enabled: true, token: 'enc:v1:test-token' }],
    bank: [{ id: 'b1', text: 'câu kho', enabled: true, used: false }],
    queue: [{ id: 'q1', text: 'comment', status: 'pending', pageId: 'p1', scheduledAt: 1 }],
    transcripts: [{ id: 't1', text: 'host nói', at: 1, source: 'auto-stt' }],
    logs: [{ id: 'l1', level: 'info', message: 'log', at: 1 }],
    rules: [{ id: 'r0', fromText: 'chị', toText: 'cj', toVariants: ['cj'], enabled: true }],
  };
  const fixture = {
    users: { 'admin@test.vn': { hash: 'scrypt$test$test' } },
    data: { 'admin@test.vn': { fb: stream } },
    revokedSessions: {}, loginAttempts: {},
    coordination: { leases: {}, transcripts: {}, revision: 0 },
  };
  let backedUp = false;
  const migrated = await loadPostgresState({
    loadBlobState: async () => structuredClone(fixture),
    backupBlobState: async () => { backedUp = true; },
  });
  assert.equal(backedUp, true);
  assert.deepEqual(_dbTest.stateCounts(migrated), _dbTest.stateCounts(fixture));

  // Hai writer sửa hai row khác nhau: cả hai phải thành công, không đè nhau.
  const writerA = await loadPostgresState();
  const writerB = await loadPostgresState();
  writerA.data['admin@test.vn'].fb.bank[0].text = 'câu kho A sửa';
  writerB.data['admin@test.vn'].fb.pages[0].name = 'Page B sửa';
  await Promise.all([savePostgresState(writerA), savePostgresState(writerB)]);
  const merged = await loadPostgresState();
  assert.equal(merged.data['admin@test.vn'].fb.bank[0].text, 'câu kho A sửa');
  assert.equal(merged.data['admin@test.vn'].fb.pages[0].name, 'Page B sửa');

  // Hai writer claim cùng một comment: đúng một thắng, một nhận STATE_CONFLICT.
  const claimA = await loadPostgresState();
  const claimB = await loadPostgresState();
  for (const [state, claimId] of [[claimA, 'claim-a'], [claimB, 'claim-b']]) {
    const item = state.data['admin@test.vn'].fb.queue[0];
    item.status = 'dispatching'; item.claimId = claimId;
  }
  const results = await Promise.allSettled([savePostgresState(claimA), savePostgresState(claimB)]);
  assert.equal(results.filter(r => r.status === 'fulfilled').length, 1);
  assert.equal(results.filter(r => r.status === 'rejected' && r.reason?.code === 'STATE_CONFLICT').length, 1);
  const reloaded = await loadPostgresState();
  assert.equal(reloaded.data['admin@test.vn'].fb.queue[0].status, 'dispatching');

  // Hai writer cùng chạm bản ghi coordination chung: đúng một thắng để
  // lease Page cùng live không bị hai tài khoản claim đồng thời.
  const coordA = await loadPostgresState();
  const coordB = await loadPostgresState();
  coordA.coordination.revision = 1;
  coordA.coordination.leases['999|111'] = { liveId: '999', graphId: '111', ownerId: 'a', expiresAt: Date.now() + 60000 };
  coordB.coordination.revision = 1;
  coordB.coordination.leases['999|222'] = { liveId: '999', graphId: '222', ownerId: 'b', expiresAt: Date.now() + 60000 };
  const coordResults = await Promise.allSettled([savePostgresState(coordA), savePostgresState(coordB)]);
  assert.equal(coordResults.filter(r => r.status === 'fulfilled').length, 1);
  assert.equal(coordResults.filter(r => r.status === 'rejected' && r.reason?.code === 'STATE_CONFLICT').length, 1);
  console.log('Postgres integration: migration + hai writer khác row + claim trùng + coordination chung + reload đạt');
} finally {
  await admin.query(`DROP TABLE IF EXISTS rules, logs, transcripts, queue_items,
    bank_comments, pages, streams, login_attempts, revoked_sessions, accounts, app_meta CASCADE`).catch(() => {});
  await admin.query('DROP FUNCTION IF EXISTS apply_state_diff(jsonb)').catch(() => {});
}
