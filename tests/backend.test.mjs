// Chạy: node --test tests/backend.test.mjs  (từ thư mục auto-cmt-web)
process.env.ADMIN_EMAIL = 'admin@test.vn';
process.env.USER2_EMAIL = 'user2@test.vn';
process.env.AUTH_SECRET = 'test-auth-secret';
process.env.TOKEN_ENC_KEY = 'test-token-key';
process.env.WORKER_KEY = 'worker-secret';
process.env.CRON_SECRET = 'cron-secret';
process.env.FB_RESOLVE = '0';
delete process.env.GEMINI_API_KEY;
delete process.env.GEMINI_MODEL;

import test from 'node:test';
import assert from 'node:assert/strict';

const mod = await import('../api/app.js');
const handler = mod.default;
const T = mod._test;

/* ----- helpers ----- */
function freshStore(initial = { users: {}, data: {} }) {
  let state = structuredClone(initial);
  const snapshots = [];
  T.setStore({
    load: async () => structuredClone(state),
    save: async s => { state = structuredClone(s); snapshots.push(structuredClone(s)); },
  });
  return { get state() { return state; }, snapshots };
}
async function call(body, { cookie = '', headers = {}, method = 'POST', url = '/api/app' } = {}) {
  const req = {
    method, url,
    headers: { ...(cookie ? { cookie } : {}), ...headers },
    async *[Symbol.asyncIterator]() { if (body !== undefined) yield Buffer.from(JSON.stringify(body)); },
  };
  let code, out = '', respHeaders = {};
  const res = {
    writeHead(c, h) { code = c; respHeaders = h; },
    end(s) { out = s; },
  };
  await handler(req, res);
  return { code, json: out ? JSON.parse(out) : {}, headers: respHeaders };
}
let lastOtp = '';
T.setMailSender(async (_email, otp) => { lastOtp = otp; });
async function login(password = 'matkhau1', email = 'admin@test.vn') {
  const r = await call({ action: 'login', email, password });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  if (r.json.otpRequired) {
    const v = await call({ action: 'adminOtpVerify', email, challengeId: r.json.challengeId, otp: lastOtp });
    assert.equal(v.code, 200, JSON.stringify(v.json));
    return v.headers['Set-Cookie'].split(';')[0];
  }
  return r.headers['Set-Cookie'].split(';')[0];
}
const mkStream = (over = {}) => Object.assign(T.streamDef('facebook'), over);
const mkPage = (over = {}) => ({
  id: 'p1', name: 'Page 1', token: T.encryptToken('EAAtoken1234'), enabled: true,
  personaKnowledge: 'low', personaSpelling: 'natural', personaProfile: '', personaNotes: '', sentCount: 0, personaVoice: 'sinh-vien', ...over,
});
const mkItem = (over = {}) => ({
  id: 'q' + Math.random().toString(36).slice(2), text: 'cj ơi.', source: 'host', pageId: 'p1',
  pageName: 'Page 1', status: 'pending', approved: true, createdAt: Date.now(),
  scheduledAt: Date.now() - 1000, attempts: 0, externalId: '', error: '', qc: { score: 90, threshold: 70, pass: true, reasons: ['fixture đạt QC'] }, ...over,
});

/* ----- 3. teencode ranh giới từ ----- */
test('normalize: không phá từ chứa chữ con (kem/nhanh/chịu), vẫn đổi từ đứng riêng', () => {
  const st = mkStream();
  const out = T.normalize('Kem này nhanh thấm, chị chịu khó bôi cho em không ạ', st);
  assert.match(out, /kem/i); assert.doesNotMatch(out, /\bke\b/);
  assert.match(out, /nhanh/); assert.doesNotMatch(out, /\bnha\b/);
  assert.match(out, /chịu/); assert.doesNotMatch(out, /cju/);
  assert.ok(out.endsWith('.'));
});
test('normalize: mỗi Page một kiểu gõ cố định, teencode mọi comment + dấu chấm cuối', () => {
  const st = mkStream();
  const page = mkPage({ id: 'page-fixed', graphId: '123456789' });
  const out1 = T.normalize('Chị ơi em không biết chị giúp em được không?', st, page);
  const out2 = T.normalize('Chị ơi em không biết chị giúp em được không?', st, page);
  assert.equal(out1, out2, 'cùng Page + cùng nội dung phải giữ kiểu gõ cố định');
  assert.ok(T.hasTeencode(out1), out1);
  assert.doesNotMatch(out1, /\p{Lu}/u, out1);
  assert.ok(out1.endsWith('.') && !out1.endsWith('..'));
  const voices = Array.from({ length: 16 }, (_, i) =>
    T.pagePersonaStyle(mkPage({ id: 'page-' + i, graphId: String(100000000 + i), personaVoice: undefined })));
  assert.ok(new Set(voices.map(v => `${v.self}/${v.host}`)).size >= 4, 'xưng hô đa dạng giữa các Page');
  assert.ok(voices.some(v => v.self === 'chị' && v.host === 'em'), 'có Page xưng chị gọi host em');
});
test('normalize: persona spelling correct giữ đúng chính tả, gỡ teencode có sẵn', () => {
  const st = mkStream();
  const page = mkPage({ personaSpelling: 'correct' });
  const out = T.normalize('cj ơi e ko biết', st, page);
  assert.match(out, /chị/); assert.match(out, /không/);
});
test('normalize: persona lowknowledge gỡ thuật ngữ, medium giữ', () => {
  const st = mkStream();
  assert.doesNotMatch(T.normalize('collagen này tốt không chị', st, mkPage()), /collagen/);
  assert.match(T.normalize('collagen này tốt không chị', st, mkPage({ personaKnowledge: 'medium' })), /collagen/);
});

/* ----- 2. scheduling cộng dồn ----- */
test('genQueue: scheduledAt cộng dồn, batch sau nối tiếp batch trước (không stacking)', async () => {
  const st = mkStream({ spacingMin: 45, spacingMax: 45, pages: [mkPage()], bank: [] });
  const a = await T.genQueue(st, 'giá bao nhiêu chị, ưu đãi hôm nay giảm còn bao nhiêu, ship về tỉnh mất mấy ngày và có freeship không chị', 'paste', { count: 3 });
  assert.equal(a.length, 2, 'trần cứng 2 comment/transcript dù cấu hình cũ là 3');
  assert.equal(a[1].scheduledAt - a[0].scheduledAt, 45000);
  const b = await T.genQueue(st, 'ship mấy ngày chị', 'paste', { count: 2 });
  assert.equal(b.length, 1, 'transcript ngắn chỉ sinh 1');
  assert.ok(b[0].scheduledAt >= a[1].scheduledAt + 45000, 'batch mới phải xếp sau item pending cuối');
  assert.equal(new Set(st.queue.map(q => q.scheduledAt)).size, st.queue.length);
});

/* ----- 5. tỉ lệ cửa sổ phiên + chống trùng + persona ----- */
test('tỉ lệ kho/host theo cửa sổ phiên, không cộng dồn vĩnh viễn', () => {
  const bank = [{ id: 'b1', text: 'câu kho một', enabled: true, used: false }];
  const old = Array.from({ length: 50 }, (_, i) => mkItem({ source: 'host', createdAt: Date.now() - 86400e3, scheduledAt: Date.now() - 86400e3 }));
  const st = mkStream({ bank, bankRatio: 50, sessionStartedAt: Date.now(), queue: old });
  assert.equal(T.shouldUseBank(st), true, 'host cũ ngoài phiên không được chặn kho');
  st.sessionStartedAt = 0;
  st.queue = Array.from({ length: 20 }, () => mkItem({ source: 'bank', status: 'sent', sentAt: Date.now() }));
  assert.equal(T.shouldUseBank(st), false, 'cửa sổ gần đây toàn kho thì nhường host');
});
test('genQueue: không trùng text trong queue gần đây, persona profile vào nội dung', async () => {
  const st = mkStream({ pages: [mkPage({ personaProfile: 'da dầu, sinh viên' })], bank: [], spacingMin: 5, spacingMax: 5 });
  const cands = T.hostComments('giá ưu đãi hôm nay sao chị', st.pages[0]);
  assert.ok(cands.some(c => /dầu|sinh viên/.test(c)), 'profile phải ảnh hưởng câu sinh');
  const made = await T.genQueue(st, 'giá hôm nay sao chị, ưu đãi giảm bao nhiêu và ship mấy ngày vậy chị', 'paste', { count: 5 });
  const keys = made.map(m => T.textKey(m.text));
  assert.equal(new Set(keys).size, keys.length);
  const more = await T.genQueue(st, 'giá hôm nay sao chị, ưu đãi giảm bao nhiêu và ship mấy ngày vậy chị', 'paste', { count: 5 });
  for (const m of more) assert.ok(!keys.includes(T.textKey(m.text)), 'không lặp câu vừa sinh: ' + m.text);
});
test('hostComments: đa dạng theo chủ đề, né câu gần đây', () => {
  const page = mkPage();
  const price = T.hostComments('giá giảm còn bao nhiêu', page);
  const ship = T.hostComments('ship về tỉnh mấy ngày', page);
  assert.ok(price.some(c => /giá|ưu đãi|giảm|mã/.test(c)));
  assert.ok(ship.some(c => /ship|giao|freeship/.test(c)));
  const recent = new Set(price.slice(0, 3).map(c => T.textKey(c)));
  const again = T.hostComments('giá giảm còn bao nhiêu', page, recent);
  assert.ok(!recent.has(T.textKey(again[0])), 'ưu tiên câu chưa dùng gần đây');
});

/* ----- 5. parse FB ID ----- */
test('parseFbId: mọi dạng link', () => {
  const cases = [
    ['https://www.facebook.com/watch/?v=123456789', '123456789'],
    ['https://www.facebook.com/watch?v=123456789', '123456789'],
    ['https://www.facebook.com/PageName/videos/123456789/', '123456789'],
    ['https://www.facebook.com/reel/123456789', '123456789'],
    ['https://www.facebook.com/reels/123456789', '123456789'],
    ['https://m.facebook.com/story.php?story_fbid=123456789&id=111', '123456789'],
    ['https://www.facebook.com/photo/?fbid=123456789', '123456789'],
    ['123456789', '123456789'],
  ];
  for (const [url, idv] of cases) assert.equal(T.parseFbId(url).id, idv, url);
  for (const url of ['https://fb.watch/abcXYZ/', 'https://www.facebook.com/share/v/abcXYZ/', 'https://www.facebook.com/share/r/abcXYZ/']) {
    const p = T.parseFbId(url);
    assert.equal(p.id, '', url); assert.equal(p.needsResolve, true, url); assert.equal(p.slug, 'abcXYZ', url);
  }
});
test('resolveFbUrl: theo redirect fb.watch ra ID số', async () => {
  const fake = async () => ({ headers: { get: () => 'https://www.facebook.com/watch/?v=987654321' } });
  const r = await T.resolveFbUrl('https://fb.watch/abc/', fake);
  assert.equal(r.id, '987654321');
});

/* ----- 6. token mã hoá / mật khẩu / session ----- */
test('token AES-GCM: mã hoá, giải mã, migrate plaintext, pubStream không lộ', () => {
  const enc = T.encryptToken('EAAsecret9999');
  assert.ok(T.isEncrypted(enc) && !enc.includes('EAAsecret'));
  assert.equal(T.decryptToken(enc), 'EAAsecret9999');
  const s = { users: {}, data: { 'admin@test.vn': { fb: mkStream({ pages: [mkPage({ token: 'EAAplain7777' })] }), tiktok: T.streamDef('tiktok') } } };
  assert.equal(T.normalizeState(s), true);
  assert.ok(T.isEncrypted(s.data['admin@test.vn'].fb.pages[0].token));
  const pub = T.pubStream(s.data['admin@test.vn'].fb);
  assert.equal(pub.pages[0].token, undefined);
  assert.equal(pub.pages[0].tokenLast4, '7777');
  assert.equal(pub.pages[0].hasToken, true);
});
test('mật khẩu scrypt+salt và nhận diện hash cũ', () => {
  const h = T.hashPassword('matkhau1');
  assert.match(h, /^scrypt\$/);
  assert.notEqual(h, T.hashPassword('matkhau1'), 'salt ngẫu nhiên');
  assert.equal(T.verifyPassword('matkhau1', h).ok, true);
  assert.equal(T.verifyPassword('sai', h).ok, false);
  const legacy = T.legacyHash('matkhau1');
  assert.deepEqual(T.verifyPassword('matkhau1', legacy), { ok: true, legacy: true });
});
test('session: exp + revoke + logoutAll cutoff', () => {
  const s = { users: {}, revokedSessions: {} };
  const tok = T.makeSession('admin@test.vn');
  const parsed = T.parseSession(tok, s);
  assert.equal(parsed.email, 'admin@test.vn');
  assert.equal(parsed.exp - parsed.iat, 12 * 3600e3, 'phiên 12 giờ (patch Claude P0)');
  assert.equal(T.parseSession(tok, s, Date.now() + 31 * 86400e3), null, 'hết hạn');
  s.revokedSessions[parsed.jti] = parsed.exp;
  assert.equal(T.parseSession(tok, s), null, 'đã revoke');
  const old = T.makeSession('admin@test.vn', Date.now() - 10000);
  s.users['admin@test.vn'] = { sessionsRevokedBefore: Date.now() };
  assert.equal(T.parseSession(old, s), null, 'logoutAll cắt session cũ');
  assert.equal(T.parseSession('admin@test.vn|deadbeef', s), null, 'session cũ không exp bị từ chối');
});

/* ----- 4. dispatch claim/retry/idempotency + 1. dispatchDue quét queue cũ ----- */
test('dispatch: claim dispatching được lưu TRƯỚC khi gọi Graph; gửi lại là duplicate', async () => {
  const st = mkStream({ mode: 'eaa_live', liveObjectId: '123456789', pages: [mkPage()] });
  const item = mkItem(); st.queue = [item];
  const savedStatuses = [];
  let fetchCalls = 0;
  T.setFetch(async () => {
    fetchCalls++;
    assert.equal(savedStatuses.at(-1), 'dispatching', 'claim phải persist trước Graph');
    return { ok: true, json: async () => ({ id: 'cmt_1' }) };
  });
  const save = async () => savedStatuses.push(item.status);
  const r = await T.dispatch(st, item, { save });
  assert.equal(r.ok, true); assert.equal(item.status, 'sent'); assert.equal(item.externalId, 'cmt_1');
  const again = await T.dispatch(st, item, { save });
  assert.equal(again.duplicate, true); assert.equal(fetchCalls, 1, 'không gọi Graph lần 2');
});
test('dispatch: retry tối đa 3 lần backoff rồi failed', async () => {
  const st = mkStream({ mode: 'eaa_live', liveObjectId: '123456789', pages: [mkPage()] });
  const item = mkItem(); st.queue = [item];
  T.setFetch(async () => ({ ok: false, json: async () => ({ error: { message: 'Graph lỗi' } }) }));
  let r = await T.dispatch(st, item, { save: async () => {} });
  assert.equal(item.status, 'pending'); assert.ok(item.retryAt > Date.now()); assert.equal(item.attempts, 1);
  r = await T.dispatch(st, item, { save: async () => {}, force: true });
  assert.equal(item.attempts, 2); assert.equal(item.status, 'pending');
  r = await T.dispatch(st, item, { save: async () => {}, force: true });
  assert.equal(item.status, 'failed'); assert.equal(r.failed, true);
  r = await T.dispatch(st, item, { save: async () => {}, force: true });
  assert.equal(r.duplicate, true, 'failed không retry vô hạn');
});
test('dispatchDue: quét item cũ tới giờ, bỏ item chưa tới giờ/chưa duyệt', async () => {
  const st = mkStream({ runState: 'running', pages: [mkPage()] });
  const old = mkItem({ text: 'câu cũ.' });
  const future = mkItem({ text: 'câu tương lai.', scheduledAt: Date.now() + 3600e3 });
  const held = mkItem({ text: 'câu chờ duyệt.', approved: false });
  st.queue = [future, held, old];
  const r = await T.dispatchDue(st, { save: async () => {} });
  assert.equal(r.dispatched, 1);
  assert.equal(old.status, 'sent'); assert.equal(future.status, 'pending'); assert.equal(held.status, 'pending');
  const stopped = mkStream({ runState: 'stopped', queue: [mkItem()] });
  assert.equal((await T.dispatchDue(stopped, {})).skipped, true);
});
test('prune: transcript/logs/queue terminal bị cắt, pending hết hạn thành failed', () => {
  const st = mkStream({
    transcripts: Array.from({ length: 150 }, (_, i) => ({ id: 't' + i, text: 'x'.repeat(3000), at: Date.now() })),
    logs: Array.from({ length: 300 }, (_, i) => ({ id: 'l' + i, at: Date.now(), level: 'info', message: 'm' })),
    queue: [mkItem({ scheduledAt: Date.now() - 25 * 3600e3 })],
  });
  T.pruneStream(st);
  assert.equal(st.transcripts.length, 100);
  assert.ok(st.transcripts[0].text.length <= 2000);
  assert.ok(st.logs.length <= 200);
  assert.equal(st.queue[0].status, 'cancelled'); // quá hạn >5 phút bỏ chống burst
});

/* ----- handler tích hợp ----- */
test('handler: login scrypt, migrate hash cũ, rate-limit, logout revoke', async () => {
  const store = freshStore();
  const cookie = await login();
  assert.match(store.state.users['admin@test.vn'].hash, /^scrypt\$/);
  const me = await call(undefined, { cookie, method: 'GET' });
  assert.equal(me.json.authed, true);
  await call({ action: 'logout' }, { cookie });
  const after = await call(undefined, { cookie, method: 'GET' });
  assert.equal(after.json.authed, false, 'logout phải revoke phía server');

  // hash cũ login đúng -> migrate
  freshStore({ users: { 'admin@test.vn': { hash: T.legacyHash('matkhau1') } }, data: {} });
  const c2 = await login();
  assert.ok(c2);
  // (state đọc qua store mới)
  // rate limit: 5 lần sai -> 429
  const store2 = freshStore({ users: { 'admin@test.vn': { hash: T.hashPassword('dung1') } }, data: {} });
  let last;
  for (let i = 0; i < 5; i++) last = await call({ action: 'login', email: 'admin@test.vn', password: 'sai' });
  assert.equal(last.code, 429);
  const locked = await call({ action: 'login', email: 'admin@test.vn', password: 'dung1' });
  assert.equal(locked.code, 429, 'đang khóa thì mật khẩu đúng cũng chờ');
  assert.ok(store2.state.loginAttempts);
});

test('transcriptCommentCount: rỗng/thưa/[SKIP]=0, ngắn=1, dài/nhiều ý=2, trần cấu hình 1–2', () => {
  assert.equal(T.transcriptCommentCount('', 2), 0);
  assert.equal(T.transcriptCommentCount('[SKIP]', 2), 0);
  assert.equal(T.transcriptCommentCount('ừ đó', 2), 0);
  assert.equal(T.transcriptCommentCount('giá hôm nay sao chị', 2), 1);
  assert.equal(T.transcriptCommentCount('giá hôm nay sao chị, ưu đãi giảm bao nhiêu, ship mấy ngày và có freeship không chị', 20), 2);
  assert.equal(T.transcriptCommentCount('giá hôm nay sao chị, ưu đãi giảm bao nhiêu, ship mấy ngày và có freeship không chị', 1), 1);
  assert.equal(T.clampCommentLimit(20), 2);
  assert.equal(T.clampCommentLimit(0), 2);
  assert.equal(T.clampCommentLimit(1), 1);
});
test('regression 23/12: comment bám Hido Ludo/Fuller/H.I./bù đắp mô, không generic', async () => {
  const transcript = 'Cái gì là Nhi, Hido Ludo thì em này là Fuller Em này là H.I. đi chất chế thì em này sẽ làm bày thẳng mắc lỗ nên thằng 2 em lại nói được Nó khác nhau hết và các bạn sẽ cũng chỉ định khác nhau hết Từ từ từ từ có tình trẻ mắc của mình đáng bệnh như thế nào thôi Đó Ludo thì sẽ sử dụng để bù đắp thật tích trên mô Đó Còn em';
  const entities = T.extractHostEntities(transcript);
  assert.ok(entities.some(e => /Hido Ludo/i.test(e)), JSON.stringify(entities));
  assert.ok(entities.some(e => /Fuller/i.test(e)), JSON.stringify(entities));
  assert.ok(entities.some(e => /H\.I\./i.test(e)), JSON.stringify(entities));
  const st = mkStream({ pages: [mkPage(), mkPage({ id: 'p2', name: 'Page 2' })], bank: [], bankRatio: 0, spacingMin: 45, spacingMax: 45 });
  const made = await T.genQueue(st, transcript, 'auto-stt', { count: 20 });
  assert.equal(made.length, 2, 'transcript dài sinh đúng 2');
  for (const item of made) {
    assert.match(item.text, /Hido Ludo|Fuller|H\.I\.|Ludo|bù đắp|bu dap|chỉ định|chi dinh/i, item.text);
    assert.doesNotMatch(item.text, /e hỏi chút|c hỏi cái này|chị ơi em hỏi cái này|hỏi thêm chút/i, item.text);
  }
});

const geminiResponse = comments => ({
  ok: true, status: 200,
  json: async () => ({ candidates: [{ content: { parts: [{ text: JSON.stringify({ comments }) }] } }] }),
});
test('Gemini: key lưu mã hoá, API/UI state không lộ key rõ', async () => {
  const store = freshStore();
  const cookie = await login();
  const secret = 'AIza-test-gemini-key-1234567890abcd';
  const r = await call({ action: 'saveAiSettings', stream: 'fb', geminiApiKey: secret, geminiModel: 'gemini-2.5-flash' }, { cookie });
  assert.equal(r.code, 200);
  assert.equal(r.json.geminiConfigured, true);
  assert.equal(r.json.geminiKeyLast4, 'abcd');
  assert.equal(r.json.geminiModel, 'gemini-3.5-flash-lite', 'model 2.5-flash đã đóng tự chuyển Flash Lite');
  assert.equal(r.json.fb.geminiApiKey, undefined);
  assert.ok(!JSON.stringify(r.json).includes(secret));
  const stored = store.state.data['admin@test.vn'].fb.geminiApiKey;
  assert.ok(T.isEncrypted(stored) && !stored.includes(secret));
});
test('Gemini mock: transcript Hido Ludo sinh ai-host bám ý, đúng 2', async () => {
  const st = mkStream({ pages: [mkPage(), mkPage({ id: 'p2', name: 'Page 2' })], bank: [], bankRatio: 0,
    geminiApiKey: T.encryptToken('AIza-test-gemini-key-1234567890abcd'), geminiKeyLast4: 'abcd' });
  let calls = 0;
  T.setFetch(async (url, opts) => {
    calls++;
    assert.match(url, /generativelanguage\.googleapis\.com\/v1beta\/models\/gemini-3\.5-flash-lite:generateContent/);
    assert.equal(opts.headers['x-goog-api-key'], 'AIza-test-gemini-key-1234567890abcd');
    const body = JSON.parse(opts.body);
    assert.match(body.contents[0].parts[0].text, /Hido Ludo/);
    return geminiResponse([calls === 1
      ? 'cj ơi Hido Ludo với Fuller khác nhau sao vậy cj.'
      : 'chỉ định này hợp tình trạng nào vậy cj.']);
  });
  const transcript = 'Hido Ludo thì em này là Fuller, em này là H.I., nó khác nhau hết và chỉ định khác nhau hết, Ludo sử dụng để bù đắp thể tích trên mô';
  const made = await T.genQueue(st, transcript, 'auto-stt', { count: 20 });
  T.setFetch(null);
  assert.equal(calls, 2); // sinh riêng theo từng Page để khóa xưng hô
  assert.equal(made.length, 2);
  assert.ok(made.every(m => m.generationSource === 'ai-host'));
  assert.match(made[0].text, /hido ludo|fuller/);
  assert.doesNotMatch(made.map(m => m.text).join(' '), /\p{Lu}/u, 'persona sai/thiếu dấu viết thường toàn bộ');
  assert.doesNotMatch(made.map(m => m.text).join(' '), /e hỏi chút|c hỏi cái này/);
});
test('Gemini mock: output generic được sửa tối đa 1 lần', async () => {
  const st = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0,
    geminiApiKey: T.encryptToken('AIza-test-gemini-key-1234567890abcd') });
  let calls = 0;
  T.setFetch(async () => (++calls === 1
    ? geminiResponse(['e hỏi chút, c ơi e hỏi cái này chút ạ.'])
    : geminiResponse(['Hido Ludo hợp trường hợp nào vậy cj.'])));
  const made = await T.genQueue(st, 'Hido Ludo hợp ai chị', 'auto-stt', { count: 2 });
  T.setFetch(null);
  assert.equal(calls, 2);
  assert.equal(made.length, 1);
  assert.equal(made[0].generationSource, 'ai-host');
});
test('Gemini timeout/quota: fallback trích ý cụ thể, không generic', async () => {
  for (const mode of ['timeout', 'quota']) {
    const st = mkStream({ pages: [mkPage(), mkPage({ id: 'p2', name: 'Page 2' })], bank: [], bankRatio: 0,
      geminiApiKey: T.encryptToken('AIza-test-gemini-key-1234567890abcd') });
    let calls = 0;
    T.setFetch(async () => {
      calls++;
      if (mode === 'timeout') { const e = Error('timeout'); e.name = 'TimeoutError'; throw e; }
      return { ok: false, status: 429, json: async () => ({ error: { message: 'quota' } }) };
    });
    const transcript = 'Hido Ludo thì em này là Fuller, em này là H.I., nó khác nhau hết và chỉ định khác nhau hết, Ludo sử dụng để bù đắp thể tích trên mô';
    const made = await T.genQueue(st, transcript, 'auto-stt', { count: 2 });
    T.setFetch(null);
    assert.equal(made.length, 2, mode);
    assert.ok(made.every(m => m.generationSource === 'fallback-host'), mode);
    assert.ok(made.every(m => /Hido Ludo|Fuller|H\.I\.|Ludo|bù đắp|bu dap|chỉ định|chi dinh/i.test(m.text)), mode);
    assert.equal(calls, mode === 'quota' ? 4 : 2, mode + ' retry có giới hạn theo từng Page');
  }
});
test('chưa có Gemini key: transcript không ý cụ thể thì SKIP, không generic', async () => {
  const st = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0 });
  const made = await T.genQueue(st, 'host nói chuyện thường ngày hôm nay', 'auto-stt', { count: 2 });
  assert.equal(made.length, 0);
});

test('persona: Restylen/Tam viết thường toàn bộ; đúng dấu giữ hoa tên riêng', async () => {
  const st = mkStream({ lowercaseStart: true });
  const natural = T.normalize('Da em phân vân Restylen với Tam, chị tư vấn giúp em với ạ', st, mkPage());
  assert.doesNotMatch(natural, /\p{Lu}/u, natural);
  assert.match(natural, /restylen/);
  assert.match(natural, /tam/);
  const correct = T.normalize('Em phân vân Restylen với Tam, chị tư vấn giúp em với ạ', st,
    mkPage({ personaSpelling: 'correct' }));
  assert.match(correct, /Restylen/);
  assert.match(correct, /Tam/);
  // Fallback không biến cụm STT nhiễu Tam thành tên dịch vụ chắc chắn.
  const fallbackStream = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0 });
  const made = await T.genQueue(fallbackStream,
    'Chị nói Restylen được tặng kèm hay Tam là tên dịch vụ vậy, đoạn tặng kèm em chưa nghe rõ',
    'auto-stt', { count: 1 });
  assert.equal(made.length, 1);
  assert.equal(made[0].generationSource, 'fallback-host');
  assert.doesNotMatch(made[0].text, /\p{Lu}/u, made[0].text);
  assert.match(made[0].text, /restylen/);
  assert.doesNotMatch(made[0].text, /\btam\b/, made[0].text);
  const prompt = T.buildGeminiPrompt({ text: 'Restylen tặng kèm hay Tam', count: 1,
    pages: [mkPage()], page: mkPage() });
  assert.match(prompt, /viết thường TOÀN BỘ/);
  assert.match(prompt, /restylen, không viết Restylen/);
  assert.match(prompt, /không khẳng định Tam là tên dịch vụ/);
});
test('Gemini 404: log message Google, ListModels tự chuyển Flash khả dụng', async () => {
  const st = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0,
    geminiApiKey: T.encryptToken('AIza-test-gemini-key-1234567890abcd'),
    geminiModel: 'gemini-9.9-flash' });
  const urls = [];
  T.setFetch(async url => {
    urls.push(url);
    if (url.includes('gemini-9.9-flash:generateContent')) return {
      ok: false, status: 404,
      json: async () => ({ error: { status: 'NOT_FOUND',
        message: 'This model models/gemini-9.9-flash is no longer available to new users.' } }),
    };
    if (url.endsWith('/v1beta/models?pageSize=1000')) return {
      ok: true, status: 200,
      json: async () => ({ models: [
        { name: 'models/gemini-3.8-flash', supportedGenerationMethods: ['generateContent'] },
        { name: 'models/gemini-3.5-flash-lite', supportedGenerationMethods: ['generateContent'] },
        { name: 'models/gemini-3.8-pro', supportedGenerationMethods: ['generateContent'] },
      ] }),
    };
    assert.match(url, /gemini-3\.5-flash-lite:generateContent/);
    return geminiResponse(['c ơi restylen được tặng kèm hay e nghe nhầm vậy c.']);
  });
  const made = await T.genQueue(st,
    'Chị nói Restylen được tặng kèm hay Tam là tên dịch vụ vậy, đoạn tặng kèm em chưa nghe rõ',
    'auto-stt', { count: 1 });
  T.setFetch(null);
  assert.equal(urls.length, 3);
  assert.equal(st.geminiModel, 'gemini-3.5-flash-lite');
  assert.equal(made[0].generationSource, 'ai-host');
  assert.doesNotMatch(made[0].text, /\p{Lu}/u, made[0].text);
  assert.doesNotMatch(st.logs.map(l => l.message).join(' '), /Gemini fallback-host/);
});
test('Gemini test action: ai-host mẫu, không vào hàng chờ, không lộ key', async () => {
  const store = freshStore();
  const cookie = await login();
  const secret = 'AIza-test-gemini-key-1234567890abcd';
  await call({ action: 'saveAiSettings', stream: 'fb', geminiApiKey: secret,
    geminiModel: 'gemini-2.5-flash' }, { cookie });
  T.setFetch(async url => {
    if (url.endsWith('/v1beta/models?pageSize=1000')) return {
      ok: true, status: 200,
      json: async () => ({ models: [
        { name: 'models/gemini-3.5-flash-lite', supportedGenerationMethods: ['generateContent'] },
      ] }),
    };
    assert.match(url, /gemini-3\.5-flash-lite:generateContent/);
    return geminiResponse(['c ơi restylen được tặng kèm hay e nghe nhầm vậy c.']);
  });
  const r = await call({ action: 'testGemini', stream: 'fb' }, { cookie });
  T.setFetch(null);
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.equal(r.json.geminiTest.ok, true);
  assert.equal(r.json.geminiTest.source, 'ai-host');
  assert.equal(r.json.geminiTest.model, 'gemini-3.5-flash-lite');
  assert.deepEqual(r.json.geminiTest.availableFlashModels, ['gemini-3.5-flash-lite']);
  assert.equal(r.json.fb.queue.length, 0, 'comment test không vào hàng chờ live');
  assert.ok(!JSON.stringify(r.json).includes(secret));
  assert.equal(store.state.data['admin@test.vn'].fb.queue.length, 0);
});

test('handler: transcript dán tay ngắn=1, dài=2', async () => {
  freshStore();
  const cookie = await login();
  await call({ action: 'saveAutoSettings', stream: 'fb', autoCommentsPerChunk: 2, commentsPerTranscript: 20, autoApprove: true }, { cookie });
  const short = await call({ action: 'addTranscript', stream: 'fb', text: 'giá hôm nay sao chị' }, { cookie });
  assert.equal(short.json.fb.queue.filter(q => q.status === 'pending').length, 1);
  const long = await call({ action: 'addTranscript', stream: 'fb', text: 'giá hôm nay sao chị, ưu đãi giảm bao nhiêu, ship mấy ngày và có freeship không chị' }, { cookie });
  assert.equal(long.json.fb.queue.filter(q => q.status === 'pending').length, 3, 'dán tay dài cộng đúng 2');
});

test('handler: workerTranscript dùng autoCommentsPerChunk + dispatch queue cũ; cron gửi item tới giờ', async () => {
  const store = freshStore();
  const cookie = await login();
  await call({ action: 'saveAutoSettings', stream: 'fb', autoCommentsPerChunk: 20, commentsPerTranscript: 20, autoApprove: true }, { cookie });
  await call({ action: 'setRun', stream: 'fb', state: 'running' }, { cookie });
  const short = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', resetAt: store.state.data['admin@test.vn'].fb.resetAt, text: 'giá hôm nay giảm nhiều chị ơi' });
  assert.equal(short.code, 200);
  assert.equal(short.json.made.length, 1, 'transcript ngắn sinh 1');
  assert.equal(short.json.config.autoCommentsPerChunk, 2, 'cấu hình cũ 20 kẹp về trần 2');
  assert.equal(short.json.config.commentsPerTranscript, 2);
  const r = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', resetAt: store.state.data['admin@test.vn'].fb.resetAt, text: 'giá hôm nay giảm nhiều chị ơi, ưu đãi còn bao nhiêu, ship về tỉnh mất mấy ngày và có freeship không chị' });
  assert.equal(r.code, 200);
  assert.equal(r.json.made.length, 2, 'transcript dài/nhiều ý sinh 2, không vượt trần');
  // ép item tới giờ rồi cron quét
  const s = store.state;
  s.data['admin@test.vn'].fb.pages = [mkPage()];
  s.data['admin@test.vn'].fb.queue.forEach(q => { q.scheduledAt = Date.now() - 1000; });
  T.setStore({ load: async () => structuredClone(s), save: async v => { store.snapshots.push(structuredClone(v)); Object.assign(s, structuredClone(v)); } });
  const noSecret = await call(undefined, { method: 'GET', url: '/api/app?cron=dispatchDue' });
  assert.equal(noSecret.code, 403);
  const cron = await call(undefined, { method: 'GET', url: '/api/app?cron=dispatchDue', headers: { authorization: 'Bearer cron-secret' } });
  assert.equal(cron.code, 200);
  assert.equal(cron.json.summary['admin@test.vn'].fb, 1, 'chống burst: mỗi lượt gửi 1');
  assert.equal(s.data['admin@test.vn'].fb.queue.filter(q => q.status === 'sent').length, 1);
});
test('handler: saveSession parse mọi dạng + fb.watch báo needsResolve', async () => {
  freshStore();
  const cookie = await login();
  let r = await call({ action: 'saveSession', stream: 'fb', liveUrl: 'https://www.facebook.com/watch/?v=123456789' }, { cookie });
  assert.equal(r.json.liveObjectId, '123456789'); assert.equal(r.json.liveNeedsResolve, false);
  r = await call({ action: 'saveSession', stream: 'fb', liveUrl: 'https://fb.watch/abcXYZ/' }, { cookie });
  assert.equal(r.json.liveObjectId, ''); assert.equal(r.json.liveNeedsResolve, true); assert.equal(r.json.liveSlug, 'abcXYZ');
  r = await call({ action: 'saveSession', stream: 'fb', liveUrl: 'https://www.facebook.com/share/v/abcXYZ/', liveObjectId: '555000111' }, { cookie });
  assert.equal(r.json.liveObjectId, '555000111', 'ID dán tay thắng slug');
});
test('handler: TikTok workerPoll claim + workerAck sent/duplicate/retry', async () => {
  freshStore();
  const cookie = await login();
  await call({ action: 'addPage', stream: 'tiktok', name: '@acc1' }, { cookie });
  await call({ action: 'saveAutoSettings', stream: 'tiktok', autoCommentsPerChunk: 1, autoApprove: true }, { cookie });
  await call({ action: 'setRun', stream: 'tiktok', state: 'running' }, { cookie });
  const bad = await call({ action: 'workerPoll', key: 'sai', email: 'admin@test.vn', stream: 'tiktok' });
  assert.equal(bad.code, 403);
  await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', text: 'ship mấy ngày vậy chị' });
  // item hẹn tương lai -> poll chưa có; ép tới giờ bằng dispatchOne? dùng poll sau khi sửa qua addTranscript không được,
  // nên kiểm tra poll rỗng trước, rồi ack flow bằng item tạo qua genQueue trực tiếp ở test dispatch.
  let poll = await call({ action: 'workerPoll', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok' });
  assert.equal(poll.code, 200);
  assert.equal(poll.json.items.length, 0, 'chưa tới giờ giãn thì worker chưa nhận');
});
test('handler: TikTok poll/ack trọn vòng với item tới giờ', async () => {
  const st = T.streamDef('tiktok');
  st.runState = 'running'; st.mode = 'eaa_live'; st.liveUrl = 'https://tiktok.com/live';
  st.pages = [mkPage({ token: '' })];
  const item = mkItem(); st.queue = [item];
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb: T.streamDef('facebook'), tiktok: st } } });
  const poll = await call({ action: 'workerPoll', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', limit: 5 });
  assert.equal(poll.json.items.length, 1);
  assert.equal(store.state.data['admin@test.vn'].tiktok.queue[0].status, 'dispatching', 'claim lưu trước khi trả worker');
  const got = poll.json.items[0];
  const ack = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', id: got.id, claimId: got.claimId, ok: true, externalId: 'tt_1' });
  assert.equal(ack.json.status, 'sent');
  const ack2 = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', id: got.id, ok: true });
  assert.equal(ack2.json.duplicate, true, 'ack trùng idempotent');
  // ack lỗi -> retry backoff
  const st2 = store.state.data['admin@test.vn'].tiktok;
  st2.queue.push(mkItem({ id: 'qfail', text: 'đặt lịch cuối tuần còn suất không.' }));
  const poll2 = await call({ action: 'workerPoll', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok' });
  const got2 = poll2.json.items.find(i => i.id === 'qfail');
  const ack3 = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', id: 'qfail', claimId: got2.claimId, ok: false, error: 'mất mạng' });
  assert.equal(ack3.json.status, 'pending');
  assert.ok(ack3.json.retryAt > Date.now());
});
test('handler: tương thích action cũ (bank/settings/rules/preview/clearDone)', async () => {
  freshStore();
  const cookie = await login();
  let r = await call({ action: 'saveBankSettings', stream: 'fb', text: 'câu kho một\ncâu kho hai', bankRatio: 50, spacingMin: 45, spacingMax: 90, hourlyLimit: 30, mode: 'dry_run' }, { cookie });
  assert.equal(r.json.fb.bank.length, 2);
  r = await call({ action: 'previewNormalize', stream: 'fb', text: 'Chị ơi kem này không khô đâu' }, { cookie });
  assert.match(r.json.text, /kem/); assert.ok(r.json.text.endsWith('.'));
  r = await call({ action: 'addTranscript', stream: 'fb', text: 'giá bao nhiêu chị' }, { cookie });
  assert.ok(r.json.fb.queue.length >= 1);
  r = await call({ action: 'clearDone', stream: 'fb' }, { cookie });
  assert.equal(r.code, 200);
  r = await call({ action: 'actionLa' }, { cookie });
  assert.equal(r.code, 400);
});

/* ----- vòng audit 23/12: từng lỗi ----- */
test('audit1: pool host không cạn sau 40 chunk', async () => {
  const st = mkStream({ pages: [mkPage()], bankRatio: 0, spacingMin: 5, spacingMax: 5 });
  let total = 0;
  for (let i = 0; i < 40; i++) { total += (await T.genQueue(st, 'host nói giá ưu đãi hôm nay chốt đơn', 'auto-stt', { count: 1 })).length; st.queue.forEach(q => { q.status = 'sent'; q.sentAt = Date.now(); }); }
  assert.equal(total, 40);
});
test('audit2: burst quá giờ bị bỏ/giãn lại, mỗi lượt gửi 1', async () => {
  const st = mkStream({ runState: 'running', pages: [mkPage()] });
  st.queue = Array.from({ length: 10 }, (_, i) => mkItem({ text: 'câu ' + i + '.', scheduledAt: Date.now() - 30 * 60e3 }));
  const r = await T.dispatchDue(st, { save: async () => {} });
  assert.equal(r.dispatched, 0);
  assert.ok(st.queue.every(q => q.status === 'cancelled'));
  const st2 = mkStream({ runState: 'running', pages: [mkPage()] });
  st2.queue = [mkItem({ text: 'một.' }), mkItem({ text: 'hai.' }), mkItem({ text: 'ba.' })];
  const r2 = await T.dispatchDue(st2, { save: async () => {} });
  assert.equal(r2.dispatched, 1);
  assert.ok(st2.queue.filter(q => q.status === 'pending').every(q => q.scheduledAt > Date.now()));
});
test('audit3+4: workerTranscript stopped/rỗng thì SKIP; đổi live dọn queue cũ', async () => {
  const store = freshStore(); const cookie = await login();
  let r = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', text: 'giá hôm nay giảm nhiều' });
  assert.equal(r.json.skipped, true);
  await call({ action: 'setRun', stream: 'fb', state: 'running' }, { cookie });
  r = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', text: '  ' });
  assert.equal(r.json.skipped, true);
  assert.equal((await T.genQueue(mkStream({ pages: [mkPage()] }), '', 'paste', { count: 3 })).length, 0);
  await call({ action: 'saveSession', stream: 'fb', liveUrl: 'https://www.facebook.com/videos/111111111' }, { cookie });
  await call({ action: 'addTranscript', stream: 'fb', text: 'giá bao nhiêu vậy chị ơi' }, { cookie });
  r = await call({ action: 'saveSession', stream: 'fb', liveUrl: 'https://www.facebook.com/videos/222222222' }, { cookie });
  assert.ok(r.json.fb.queue.every(q => q.status !== 'pending'), 'queue live cũ đã huỷ');
});
test('audit5: page tắt không gửi; item chưa page được gán lại', async () => {
  const st = mkStream({ mode: 'dry_run', pages: [mkPage({ enabled: false })] });
  const item = mkItem(); st.queue = [item];
  assert.equal((await T.dispatch(st, item, { save: async () => {} })).postponed, true, 'Page tắt không hủy comment, chờ Page khác/hạn hủy'); assert.equal(item.status, 'pending');
  const st2 = mkStream({ mode: 'dry_run', pages: [mkPage()] });
  const item2 = mkItem({ pageId: null, pageName: '' }); st2.queue = [item2];
  assert.equal((await T.dispatch(st2, item2, { save: async () => {} })).ok, true);
  assert.equal(item2.pageId, 'p1');
});
test('audit6+7: workerConfig/Heartbeat + TikTok dry-run ack sạch + claimId', async () => {
  const st = T.streamDef('tiktok'); st.runState = 'running'; st.pages = [mkPage({ token: '' })];
  st.queue = [mkItem({ id: 'qtd' })];
  freshStore({ users: {}, data: { 'admin@test.vn': { fb: T.streamDef('facebook'), tiktok: st } } });
  let r = await call({ action: 'workerConfig', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok' });
  assert.equal(r.code, 200); assert.ok(r.json.config);
  r = await call({ action: 'workerHeartbeat', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', status: 'running' });
  assert.equal(r.code, 200);
  const poll = await call({ action: 'workerPoll', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok' });
  const got = poll.json.items[0]; assert.ok(got.claimId);
  const ack = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', id: got.id, claimId: got.claimId, ok: false, status: 'dry_run', dryRun: true });
  assert.equal(ack.json.status, 'dry_run');
});
test('audit9+16: claim hết hạn không tự gửi lại; normalize hoa; parseFbId host lạ', () => {
  const st = mkStream({ queue: [mkItem({ status: 'dispatching', claimedAt: Date.now() - 10 * 60e3 })] });
  T.pruneStream(st); assert.equal(st.queue[0].status, 'failed');
  assert.equal(T.normalize('CHỊ ƠI KHÔNG ĐƯỢC', mkStream()).includes('ƠI'), false);
  assert.equal(T.parseFbId('https://evil.com/videos/123456789').id, '');
});

/* ----- Gemini P0-P2: ranh giới từ khóa / dừng khẩn cấp / pool dài / xung đột state ----- */
test('gemini: khớp chủ đề theo ranh giới từ, không khớp trong từ khác', () => {
  assert.equal(T.hasPhrase('đang xem system mạnh mẽ', ['da', 'tem', 'mã']), false);
  assert.equal(T.hasPhrase('da khô, có tem, nhập mã giảm', ['da', 'tem', 'mã']), true);
  const generic = T.hostComments('đang xem system này mạnh mẽ thật', mkPage());
  assert.ok(!generic.some(c => /chính hãng|tem không|mã giảm/.test(c)), 'không kích hoạt nhầm chủ đề tem/mã');
  const price = T.hostComments('nhập mã giảm giá hôm nay', mkPage());
  assert.ok(price.some(c => /mã|giá|giảm/.test(c)));
});
test('gemini: pool host đủ đa dạng cho live dài (120 lượt không lặp trong cửa sổ 30)', async () => {
  const st = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0, spacingMin: 5, spacingMax: 5 });
  const seen = [];
  for (let i = 0; i < 120; i++) {
    const made = await T.genQueue(st, 'giá ưu đãi hôm nay chốt đơn tặng quà', 'paste', { count: 1 });
    assert.equal(made.length, 1, 'chunk ' + i + ' vẫn sinh comment');
    const key = T.textKey(made[0].text);
    assert.ok(!seen.slice(-30).includes(key), 'không lặp trong 30 câu gần nhất: ' + made[0].text);
    seen.push(key);
    st.queue.forEach(q => { q.status = 'sent'; q.sentAt = Date.now(); });
  }
  assert.ok(new Set(seen).size >= 60, 'đa dạng thật, không chỉ vài câu quay vòng: ' + new Set(seen).size);
});
test('gemini: Dừng khẩn cấp tự ghi lại khi xung đột state, huỷ pending, không bị từ chối', async () => {
  const st = T.streamDef('facebook');
  st.runState = 'running';
  st.queue = [mkItem({ id: 'qstop1' }), mkItem({ id: 'qstop2', status: 'sent', sentAt: Date.now() })];
  let state = { users: {}, data: { 'admin@test.vn': { fb: st, tiktok: T.streamDef('tiktok') } } };
  let saveCalls = 0;
  T.setStore({
    load: async () => structuredClone(state),
    save: async s => {
      saveCalls++;
      // Lần ghi đầu của lượt dừng giả lập instance khác vừa ghi trước (xung đột ETag)
      if (saveCalls === 3) { const e = Error('etag mismatch'); e.code = 'STATE_CONFLICT'; throw e; }
      state = structuredClone(s);
    },
  });
  const cookie = await login(); // OTP challenge + verify = saveCalls 1-2
  const r = await call({ action: 'setRun', stream: 'fb', state: 'stopped' }, { cookie });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.equal(r.json.emergencyStop, true);
  assert.equal(r.json.cancelled, 1);
  assert.equal(state.data['admin@test.vn'].fb.runState, 'stopped');
  assert.equal(state.data['admin@test.vn'].fb.queue.find(q => q.id === 'qstop1').status, 'cancelled');
  assert.equal(state.data['admin@test.vn'].fb.queue.find(q => q.id === 'qstop2').status, 'sent');
});
test('race-blob: xung đột ETag ở action an toàn được server tự chạy lại, hết xung đột thì thành công', async () => {
  let state = { users: {}, data: {} };
  let conflictsLeft = 0;
  T.setStore({
    load: async () => structuredClone(state),
    save: async s => {
      if (conflictsLeft > 0) { conflictsLeft--; const e = Error('precondition failed'); e.code = 'STATE_CONFLICT'; throw e; }
      state = structuredClone(s);
    },
  });
  const cookie = await login();
  conflictsLeft = 2; // 2 lượt đầu xung đột, lượt 3 ghi được
  const r = await call({ action: 'saveSettings', stream: 'fb', bankRatio: 10 }, { cookie });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.equal(state.data['admin@test.vn'].fb.bankRatio, 10);
});
test('race-blob: xung đột ETag kéo dài hết lượt tự chạy lại mới trả 409 retryable, không ghi đè', async () => {
  let state = { users: {}, data: {} };
  let failSave = false;
  T.setStore({
    load: async () => structuredClone(state),
    save: async s => {
      if (failSave) { const e = Error('precondition failed'); e.code = 'STATE_CONFLICT'; throw e; }
      state = structuredClone(s);
    },
  });
  const cookie = await login();
  failSave = true;
  const r = await call({ action: 'saveSettings', stream: 'fb', bankRatio: 10 }, { cookie });
  assert.equal(r.code, 409);
  assert.equal(r.json.retryable, true);
});
test('cron-hobby: workerHeartbeat quét dispatch FB tới giờ (web đóng, host im lặng vẫn gửi)', async () => {
  const fb = T.streamDef('facebook');
  fb.runState = 'running'; fb.mode = 'dry_run'; fb.pages = [mkPage()];
  fb.queue = [mkItem({ id: 'q-hb' })];
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const r = await call({ action: 'workerHeartbeat', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', status: 'transcript' });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.equal(r.json.dispatched.length, 1);
  assert.equal(store.state.data['admin@test.vn'].fb.queue.find(q => q.id === 'q-hb').status, 'sent');
  // TikTok heartbeat không dispatch (giữ cơ chế pull/ack, chưa chạy gửi thật)
  const tt = T.streamDef('tiktok');
  tt.runState = 'running'; tt.mode = 'dry_run'; tt.pages = [mkPage()]; tt.queue = [mkItem({ id: 'q-tt' })];
  const store2 = freshStore({ users: {}, data: { 'admin@test.vn': { fb: T.streamDef('facebook'), tiktok: tt } } });
  const r2 = await call({ action: 'workerHeartbeat', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', status: 'running' });
  assert.equal(r2.code, 200);
  assert.equal(store2.state.data['admin@test.vn'].tiktok.queue.find(q => q.id === 'q-tt').status, 'pending');
});

/* ----- chu trình audit 23/12 vòng 2 ----- */
test('audit-v2: comment cancelled/dry_run/needs_review không gửi lại được', async () => {
  for (const status of ['cancelled', 'dry_run', 'needs_review']) {
    const st = mkStream({ mode: 'dry_run', pages: [mkPage()] });
    const item = mkItem({ status });
    const r = await T.dispatch(st, item, { force: true, manual: true });
    assert.equal(r.terminal, true, status); assert.equal(item.status, status);
  }
});
test('audit-v2: liveObjectId không phải số bị chặn trước Graph (không chèn đường khác)', async () => {
  let called = 0; T.setFetch(async () => { called++; return { ok: true, json: async () => ({ id: '9' }) }; });
  const st = mkStream({ mode: 'eaa_live', liveObjectId: 'me/feed#', pages: [mkPage()] });
  const item = mkItem();
  const r = await T.dispatch(st, item, {});
  assert.equal(called, 0); assert.match(r.error, /Graph object ID/);
  T.setFetch(null);
});
test('audit-v2: Graph timeout -> needs_review, không tự retry', async () => {
  T.setFetch(async () => { const e = Error('timeout'); e.name = 'TimeoutError'; throw e; });
  const st = mkStream({ mode: 'eaa_live', liveObjectId: '123456789', pages: [mkPage()] });
  const item = mkItem();
  const r = await T.dispatch(st, item, {});
  assert.equal(r.needsReview, true); assert.equal(item.status, 'needs_review'); assert.equal(item.retryAt, 0);
  T.setFetch(null);
});
test('audit-v2: workerAck bắt claimId + dispatching; workerTranscript dedupe chunkId', async () => {
  const tt = Object.assign(T.streamDef('tiktok'), { runState: 'running', mode: 'dry_run', pages: [mkPage()],
    queue: [mkItem({ id: 'j1', status: 'pending' })] });
  const fb = T.streamDef('facebook'); fb.runState = 'running'; fb.pages = [mkPage()]; fb.bankRatio = 0;
  freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: tt } } });
  const ackNoClaim = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', id: 'j1', ok: true });
  assert.equal(ackNoClaim.code, 409);
  const poll = await call({ action: 'workerPoll', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok' });
  const claimId = poll.json.items[0].claimId; assert.ok(claimId);
  const ackWrong = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', id: 'j1', ok: true, claimId: 'sai' });
  assert.equal(ackWrong.code, 409);
  const ackOk = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', id: 'j1', ok: false, dryRun: true, status: 'dry_run', claimId });
  assert.equal(ackOk.code, 200); assert.equal(ackOk.json.status, 'dry_run');
  const t1 = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', text: 'host đang nói về giá ưu đãi hôm nay', chunkId: 'chunk-1' });
  const t2 = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', text: 'host đang nói về giá ưu đãi hôm nay', chunkId: 'chunk-1' });
  assert.equal(t1.json.made.length, 1); assert.equal(t2.json.duplicate, true); assert.equal(t2.json.made.length, 0);
});
test('audit-v2: deletePage không huỷ pending của Page; saveSession chặn Graph ID lạ; setRun chặn state lạ', async () => {
  const fb = T.streamDef('facebook'); fb.pages = [mkPage()]; fb.queue = [mkItem({ id: 'q-del' })];
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  const bad = await call({ action: 'saveSession', stream: 'fb', liveUrl: 'https://facebook.com/x', liveObjectId: 'me/feed' }, { cookie });
  assert.equal(bad.code, 400);
  const badRun = await call({ action: 'setRun', stream: 'fb', state: 'hack' }, { cookie });
  assert.equal(badRun.code, 400);
  await call({ action: 'deletePage', stream: 'fb', id: 'p1' }, { cookie });
  assert.equal(store.state.data['admin@test.vn'].fb.queue[0].status, 'pending', 'xóa Page không hủy comment'); assert.equal(store.state.data['admin@test.vn'].fb.queue[0].pageId, null);
});
test('live 23/12: strongEtag bỏ prefix W/ của Blob get để put ifMatch không 409', () => {
  assert.equal(T.strongEtag('W/"abc123"'), '"abc123"');
  assert.equal(T.strongEtag('"abc123"'), '"abc123"');
  assert.equal(T.strongEtag(null), null);
  assert.equal(T.strongEtag(undefined), null);
});
test('live 23/12: hostComments không lặp ạ ạ / chị ơi chị ơi', () => {
  for (let i = 0; i < 30; i++) {
    for (const c of T.hostComments('giá ưu đãi hôm nay chốt đơn tặng quà', null)) {
      assert.ok(!/ạ ạ/.test(c), c);
      assert.ok(!/^chị ơi chị/.test(c), c);
    }
  }
});

/* ----- quy mô ~80 Page ----- */
test('scale80: backlog horizon chặn sinh comment hẹn quá xa (lạc ngữ cảnh)', async () => {
  const st = mkStream({ bankRatio: 0, spacingMin: 45, spacingMax: 90,
    pages: Array.from({ length: 80 }, (_, i) => mkPage({ id: 'p' + i, name: 'Page ' + i, graphId: String(1000 + i) })) });
  let made = 0;
  for (let c = 0; c < 60; c++) made += (await T.genQueue(st, 'host nói giá ưu đãi hôm nay chốt đơn', 'auto-stt', { count: 1 })).length;
  assert.ok(made < 60, 'phải dừng sinh khi hàng chờ hẹn quá xa, made=' + made);
  const horizon = Math.max(...st.queue.map(q => q.scheduledAt));
  assert.ok(horizon < Date.now() + 20 * 60e3, 'horizon không phình tới hàng giờ');
  assert.equal(new Set(st.queue.map(q => q.suggestedPageId)).size, made, 'Page dự kiến chia đều, pending không khóa Page'); assert.ok(st.queue.every(q => q.pageId === null));
});
test('scale80: token chết tự tắt Page + trả comment gán Page khác, không đốt attempts', async () => {
  const st = mkStream({ mode: 'eaa_live', liveObjectId: '123456', hourlyLimit: 100,
    pages: [mkPage({ id: 'dead', graphId: '111' }), mkPage({ id: 'ok', name: 'Page OK', graphId: '222' })] });
  const item = mkItem({ pageId: 'dead', pageName: 'Page 1' }); st.queue = [item];
  T.setFetch(async () => ({ ok: false, status: 400, json: async () => ({ error: { message: 'Session expired', code: 190 } }) }));
  const r = await T.dispatch(st, item, { save: async () => {} });
  T.setFetch(null);
  assert.equal(r.reassigned, true);
  assert.equal(st.pages[0].enabled, false);
  assert.equal(item.status, 'pending'); assert.equal(item.pageId, null); assert.equal(item.attempts, 0);
});
test('scale80: Graph rate-limit cho Page cooldown + gán lại, không failed', async () => {
  const st = mkStream({ mode: 'eaa_live', liveObjectId: '123456', hourlyLimit: 100, pages: [mkPage()] });
  const item = mkItem({}); st.queue = [item];
  T.setFetch(async () => ({ ok: false, status: 400, json: async () => ({ error: { message: 'rate limit', code: 613 } }) }));
  const r = await T.dispatch(st, item, { save: async () => {} });
  T.setFetch(null);
  assert.equal(r.reassigned, true);
  assert.ok(st.pages[0].cooldownUntil > Date.now());
  assert.equal(item.status, 'pending');
});
test('scale80: addPages hàng loạt dedupe trùng + lỗi từng dòng không hỏng lô; bulkPages/bulkBank 1 request', async () => {
  const store = freshStore(); const cookie = await login();
  T.setFetch(async url => {
    const u = String(url);
    if (u.includes('/me/accounts')) return { ok: true, json: async () => ({ data: [] }) };
    if (u.includes('/me/permissions')) return { ok: true, json: async () => ({ data: [{ permission: 'pages_manage_engagement', status: 'granted' }] }) };
    const tok = decodeURIComponent(u.split('access_token=')[1] || '');
    if (tok === 'bad') return { ok: false, status: 400, json: async () => ({ error: { message: 'bad token' } }) };
    return { ok: true, json: async () => ({ id: 'gid-' + tok, name: 'Page ' + tok }) };
  });
  const r = await call({ action: 'addPages', stream: 'fb', pages: [
    { token: 't1' }, { token: 't2' }, { token: 't1' }, { token: 'bad' },
  ] }, { cookie });
  T.setFetch(null);
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.equal(r.json.addedPages, 2);
  assert.equal(r.json.fb.pages.length, 2);
  assert.ok(r.json.fb.pages.every(p => p.token === undefined && p.tokenLast4));
  const ids = r.json.fb.pages.map(p => p.id);
  const off = await call({ action: 'bulkPages', stream: 'fb', ids, enabled: false }, { cookie });
  assert.equal(off.json.changed, 2);
  assert.ok(off.json.fb.pages.every(p => !p.enabled));
  await call({ action: 'saveBank', stream: 'fb', text: 'câu một\ncâu hai\ncâu một' }, { cookie });
  const bankIds = store.state.data['admin@test.vn'].fb.bank.map(b => b.id);
  assert.equal(bankIds.length, 2, 'kho dedupe');
  const del = await call({ action: 'bulkBank', stream: 'fb', ids: bankIds, op: 'delete' }, { cookie });
  assert.equal(del.json.changed, 2);
});
test('scale80: verifyFbToken phân trang /me/accounts quá 100 Page', async () => {
  let calls = 0;
  T.setFetch(async url => {
    const u = String(url); calls++;
    if (u.includes('/me?')) return { ok: true, json: async () => ({ id: 'su1', name: 'SU' }) };
    if (u.includes('after=page2')) return { ok: true, json: async () => ({ data: [{ id: '999', name: 'Page đích', access_token: 'tok999', tasks: ['MODERATE'] }] }) };
    return { ok: true, json: async () => ({
      data: Array.from({ length: 100 }, (_, i) => ({ id: String(i), name: 'P' + i, access_token: 't' + i, tasks: ['MODERATE'] })),
      paging: { next: 'https://graph.facebook.com/v21.0/me/accounts?after=page2' },
    }) };
  });
  const v = await T.verifyFbToken('sutoken', '999');
  T.setFetch(null);
  assert.equal(v.id, '999'); assert.equal(v.token, 'tok999'); assert.ok(calls >= 3);
});
test('verifyFbToken: Graph ID ở ô url được ưu tiên trước tên Page', async () => {
  T.setFetch(async url => {
    const u = String(url);
    if (u.includes('/me?')) return { ok: true, json: async () => ({ id: 'su1', name: 'SU' }) };
    return { ok: true, json: async () => ({ data: [
      { id: '111111', name: 'Thu Hà', access_token: 'tok111', tasks: ['MODERATE'] },
      { id: '1597863020067377', name: 'Thu Hà', access_token: 'tokThuHa', tasks: ['MODERATE'] },
    ] }) };
  });
  const v = await T.verifyFbToken('sutoken', { name: ' Thu Hà ', url: ' 1597863020067377 ' });
  assert.equal(v.id, '1597863020067377');
  assert.equal(v.token, 'tokThuHa');
  const missing = await T.verifyFbToken('sutoken', { name: 'Thu Hà', url: '222222' });
  assert.match(missing.error, /không có quyền truy cập Page Graph ID 222222/);
  T.setFetch(async url => {
    const u = String(url);
    if (u.includes('/thu.ha.42776?')) return { ok: true, json: async () => ({ id: '1597863020067377', name: 'Thu Hà' }) };
    if (u.includes('/me?')) return { ok: true, json: async () => ({ id: 'su1', name: 'SU' }) };
    return { ok: true, json: async () => ({ data: [
      { id: '111111', name: 'Thu Hà', access_token: 'tok111', tasks: ['MODERATE'] },
      { id: '1597863020067377', name: 'Thu Hà', access_token: 'tokThuHa', tasks: ['MODERATE'] },
    ] }) };
  });
  const byLink = await T.verifyFbToken('sutoken', { name: 'Thu Hà', url: 'https://www.facebook.com/thu.ha.42776?locale=vi_VN' });
  T.setFetch(null);
  assert.equal(byLink.id, '1597863020067377');
  assert.equal(byLink.token, 'tokThuHa');
});
test('tiktok-live: poll kèm liveUrl từng job + ack needs_review terminal', async () => {
  const st = T.streamDef('tiktok');
  st.runState = 'running'; st.mode = 'eaa_live';
  st.liveUrl = 'https://www.tiktok.com/@shop/live';
  st.pages = [mkPage({ token: '', name: '@acc1' })];
  st.queue = [mkItem({ id: 'qtt1' })];
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb: T.streamDef('facebook'), tiktok: st } } });
  const poll = await call({ action: 'workerPoll', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok' });
  assert.equal(poll.json.items[0].liveUrl, 'https://www.tiktok.com/@shop/live');
  assert.equal(poll.json.dryRun, false);
  const got = poll.json.items[0];
  const ack = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok', id: got.id, claimId: got.claimId, ok: false, status: 'needs_review', error: 'đã bấm gửi chưa kiểm chứng được' });
  assert.equal(ack.json.status, 'needs_review');
  const item = store.state.data['admin@test.vn'].tiktok.queue[0];
  assert.equal(item.status, 'needs_review');
  assert.equal(item.retryAt, 0, 'needs_review không tự retry gây trùng');
  const poll2 = await call({ action: 'workerPoll', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok' });
  assert.equal(poll2.json.items.length, 0, 'needs_review không phát lại cho worker');
});

test('postgres: flatten state tách bảng và giữ token/key mã hoá, kho, queue', async () => {
  const { _dbTest } = await import('../api/db.js');
  const fb = T.streamDef('facebook');
  fb.pages = [mkPage({ id: 'p1', graphId: '111', token: 'enc:v1:token' })];
  fb.bank = [{ id: 'b1', text: 'câu kho', enabled: true, used: false }];
  fb.queue = [mkItem({ id: 'q1', pageId: 'p1' })];
  fb.transcripts = [{ id: 't1', text: 'host nói', at: 1, source: 'auto-stt' }];
  fb.logs = [{ id: 'l1', level: 'info', message: 'log', at: 1 }];
  fb.geminiApiKey = 'enc:v1:key'; fb.geminiModel = 'gemini-3.5-flash-lite';
  const state = { users: { 'admin@test.vn': { hash: 'scrypt$x$y' } },
    data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } },
    revokedSessions: {}, loginAttempts: {} };
  const flat = _dbTest.flattenState(state);
  const tables = [...flat.values()].map(x => x.table);
  for (const table of ['accounts','streams','pages','bank_comments','queue_items','transcripts','logs','rules']) {
    assert.ok(tables.includes(table), table);
  }
  assert.equal([...flat.values()].find(x => x.table === 'pages').row.token_encrypted, 'enc:v1:token');
  assert.equal([...flat.values()].find(x => x.table === 'streams' && x.row.stream_key === 'fb')
    .row.gemini_key_encrypted, 'enc:v1:key');
  assert.deepEqual(_dbTest.stateCounts(state), {
    accounts: 1, streams: 2, pages: 1, bank: 1, queue: 1, pending: 1,
    transcripts: 1, logs: 1, rules: 16, geminiConfiguredStreams: 1, coordinationLeases: 0,
  });
});
test('postgres: saveDiff claim queue có điều kiện pending + version', async () => {
  const { _dbTest } = await import('../api/db.js');
  const fb = T.streamDef('facebook');
  fb.pages = [mkPage({ id: 'p1', graphId: '111' })];
  fb.queue = [mkItem({ id: 'q1', pageId: 'p1', status: 'pending' })];
  const state = { users: {}, data: { 'admin@test.vn': { fb } }, revokedSessions: {}, loginAttempts: {} };
  const baseline = new Map([..._dbTest.flattenState(state)].map(([k, v]) => [k, { ...v, version: 3 }]));
  fb.queue[0].status = 'dispatching'; fb.queue[0].claimId = 'claim-1';
  const queries = [];
  const client = { query: async (sql, params) => { queries.push({ sql, params }); return { rowCount: 1, rows: [] }; } };
  await _dbTest.saveDiff(client, baseline, _dbTest.flattenState(state));
  const claim = queries.find(q => q.sql.startsWith('UPDATE queue_items'));
  assert.ok(claim.sql.includes('version=$'));
  assert.ok(claim.sql.includes("status='pending'"));
  assert.ok(claim.params.includes(3));
});


/* ----- điều phối 2 tài khoản cùng live, pool Page giống nhau ----- */
function coordFixture(overA = {}, overB = {}) {
  const bank = () => [
    { id: 'b1', text: 'câu kho một cho live này.', enabled: true, used: false },
    { id: 'b2', text: 'câu kho hai khác hẳn câu một.', enabled: true, used: false },
    { id: 'b3', text: 'câu kho ba hỏi thêm thông tin.', enabled: true, used: false },
    { id: 'b4', text: 'câu kho bốn xin tư vấn kỹ hơn.', enabled: true, used: false },
  ];
  const pages = prefix => [
    mkPage({ id: prefix + 'p1', name: 'Page Một', graphId: '111111' }),
    mkPage({ id: prefix + 'p2', name: 'Page Hai', graphId: '222222' }),
  ];
  const fbA = mkStream({ runState: 'running', mode: 'dry_run', liveObjectId: '999999',
    bankRatio: 100, bank: bank(), pages: pages('a'), spacingMin: 45, spacingMax: 45, hourlyLimit: 30, ...overA });
  const fbB = mkStream({ runState: 'running', mode: 'dry_run', liveObjectId: '999999',
    bankRatio: 100, bank: bank(), pages: pages('b'), spacingMin: 45, spacingMax: 45, hourlyLimit: 30, ...overB });
  const state = { users: {}, revokedSessions: {}, loginAttempts: {},
    coordination: { leases: {}, transcripts: {}, revision: 0 },
    data: {
      'admin@test.vn': { fb: fbA, tiktok: T.streamDef('tiktok') },
      'user2@test.vn': { fb: fbB, tiktok: T.streamDef('tiktok') },
    } };
  return { state, fbA, fbB,
    ctxA: { coordination: { state, email: 'admin@test.vn' } },
    ctxB: { coordination: { state, email: 'user2@test.vn' } } };
}
test('coordination: 2 tài khoản cùng live + pool giống nhau nhận Page đích khác nhau, không trùng nội dung/rate', async () => {
  const { state, fbA, fbB, ctxA, ctxB } = coordFixture();
  const transcript = 'host đang nói ưu đãi hôm nay và cách dùng sản phẩm này';
  const madeA = await T.genQueue(fbA, transcript, 'auto-stt', { count: 1, ...ctxA });
  const madeB = await T.genQueue(fbB, transcript, 'auto-stt', { count: 1, ...ctxB });
  assert.equal(madeA.length, 1); assert.equal(madeB.length, 1);
  assert.equal(madeA[0].pageId, null); assert.equal(madeB[0].pageId, null); assert.notEqual(madeA[0].suggestedPageId, madeB[0].suggestedPageId, 'Page dự kiến khác nhau, gán thật lúc dispatch');
  assert.notEqual(T.textKey(madeA[0].text), T.textKey(madeB[0].text));
  assert.ok(madeB[0].scheduledAt - madeA[0].scheduledAt >= 45000, 'rate toàn cục không nhân đôi');
  const status = T.coordinationStatus(T.coordinationContext(fbB, ctxB));
  assert.equal(status.participants, 2);
  assert.equal(status.leases.length, 0, 'pending không giữ lease Page');
  assert.equal(status.globalSpacingSec, 45);
  assert.equal(status.globalHourlyLimit, 30);
  assert.doesNotMatch(JSON.stringify(status), /admin@test|user2@test|EAAtoken/);
  // Cùng worker/transcript lặp lại cho chính tài khoản A: không sinh thêm.
  assert.equal((await T.genQueue(fbA, transcript, 'auto-stt', { count: 1, ...ctxA })).length, 0);
  assert.equal(fbA.queue.length, 1);
  assert.ok(state.coordination.revision >= 2, 'coordination là bản ghi chung để transaction chống race');
});
test('coordination: claim cùng Page bị gán lại Page khác; hết Page thì hoãn, lease hết hạn/dừng thì nhả', async () => {
  const { state, fbA, fbB, ctxA, ctxB } = coordFixture();
  const contextA = T.coordinationContext(fbA, ctxA);
  assert.equal(T.reserveCoordinationPage(contextA, fbA.pages[0]), true);
  const item = mkItem({ id: 'qb1', pageId: 'bp1', pageName: 'Page Một', text: 'câu của tài khoản hai.' });
  fbB.queue = [item];
  const sent = await T.dispatch(fbB, item, { save: async () => {}, ...ctxB });
  assert.equal(sent.ok, true);
  assert.equal(item.pageId, 'bp2', 'không claim Graph Page 111111 đang do tài khoản kia giữ');
  assert.equal(item.coordination.graphId, '222222');

  const only = coordFixture({}, { pages: [mkPage({ id: 'bp1', name: 'Page Một', graphId: '111111' })] });
  T.reserveCoordinationPage(T.coordinationContext(only.fbA, only.ctxA), only.fbA.pages[0]);
  const blocked = mkItem({ id: 'qb2', pageId: 'bp1', pageName: 'Page Một', text: 'câu bị hoãn vì trùng Page.' });
  only.fbB.queue = [blocked];
  const postponed = await T.dispatch(only.fbB, blocked, { save: async () => {}, ...only.ctxB });
  assert.equal(postponed.postponed, true); assert.equal(postponed.coordination, true);
  assert.equal(blocked.status, 'pending');
  // Dừng tài khoản A nhả lease ngay; lease quá hạn cũng tự bị prune.
  assert.equal(T.releaseCoordinationForAccount(only.state, 'admin@test.vn', '999999'), 1);
  assert.equal(T.coordinationStatus(T.coordinationContext(only.fbB, only.ctxB)).leases.length, 0);
  T.reserveCoordinationPage(T.coordinationContext(only.fbA, only.ctxA), only.fbA.pages[0],
    { expiresAt: Date.now() - 1000 });
  assert.equal(T.pruneCoordination(only.state), true);
  assert.equal(Object.keys(only.state.coordination.leases).length, 0);
  assert.ok(state.coordination);
});
test('coordination: dispatch chống trùng nội dung, giãn toàn cục và trần giờ toàn cục', async () => {
  const dup = coordFixture();
  dup.fbA.queue = [mkItem({ id: 'qa-dup', pageId: 'ap1', text: 'câu trùng giữa hai tài khoản.', status: 'sent',
    sentAt: Date.now() - 10 * 60e3, sentMode: 'eaa_live', createdAt: Date.now() - 11 * 60e3 })];
  const dupItem = mkItem({ id: 'qb-dup', pageId: 'bp2', pageName: 'Page Hai', text: 'cau trung giua hai tai khoan' });
  dup.fbB.queue = [dupItem];
  const dupResult = await T.dispatch(dup.fbB, dupItem, { save: async () => {}, ...dup.ctxB });
  assert.equal(dupResult.cancelled, true); assert.match(dupItem.error, /Chống lặp|Trùng nội dung/);

  const rate = coordFixture();
  rate.fbA.queue = [mkItem({ id: 'qa-rate', pageId: 'ap1', text: 'câu vừa gửi của tài khoản một.', status: 'sent',
    sentAt: Date.now() - 1000, sentMode: 'eaa_live' })];
  const rateItem = mkItem({ id: 'qb-rate', pageId: 'bp2', pageName: 'Page Hai', text: 'đặt lịch cuối tuần còn suất không.' });
  rate.fbB.queue = [rateItem];
  const rateResult = await T.dispatch(rate.fbB, rateItem, { save: async () => {}, ...rate.ctxB });
  assert.equal(rateResult.postponed, true); assert.match(rateItem.error, /giãn cách toàn cục 45s/);
  assert.ok(rateItem.retryAt > Date.now() + 40000);

  const hourly = coordFixture({ hourlyLimit: 1 }, { hourlyLimit: 1 });
  hourly.fbA.queue = [mkItem({ id: 'qa-hour', pageId: 'ap1', text: 'câu đã gửi trong giờ này.', status: 'sent',
    sentAt: Date.now() - 10 * 60e3, sentMode: 'eaa_live' })];
  const hourItem = mkItem({ id: 'qb-hour', pageId: 'bp2', pageName: 'Page Hai', text: 'đặt lịch cuối tuần còn suất không.' });
  hourly.fbB.queue = [hourItem];
  const hourResult = await T.dispatch(hourly.fbB, hourItem, { save: async () => {}, ...hourly.ctxB });
  assert.equal(hourResult.postponed, true); assert.match(hourItem.error, /giới hạn toàn cục 1\/giờ/);
});
test('coordination handler: hai worker cùng transcript/live sinh hai queue khác Page, dừng một bên không kẹt bên kia', async () => {
  const { state, fbA, fbB } = coordFixture({ spacingMin: 5, spacingMax: 5 }, { spacingMin: 5, spacingMax: 5 });
  const store = freshStore(state);
  const transcript = 'host đang giới thiệu ưu đãi và hướng dẫn cách dùng hôm nay';
  const a = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn',
    stream: 'fb', chunkId: 'chunk-a', text: transcript });
  const b = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'user2@test.vn',
    stream: 'fb', chunkId: 'chunk-b', text: transcript });
  assert.equal(a.code, 200, JSON.stringify(a.json)); assert.equal(b.code, 200, JSON.stringify(b.json));
  assert.equal(a.json.made.length, 1); assert.equal(b.json.made.length, 1);
  const qa = store.state.data['admin@test.vn'].fb.queue[0];
  const qb = store.state.data['user2@test.vn'].fb.queue[0];
  assert.equal(qa.pageId, null); assert.equal(qb.pageId, null); assert.notEqual(qa.suggestedPageId, qb.suggestedPageId);
  assert.notEqual(T.textKey(qa.text), T.textKey(qb.text));
  assert.equal(b.json.config.coordination.leases.length, 0, 'pending không giữ lease Page/tài khoản');
  assert.doesNotMatch(JSON.stringify(b.json.config.coordination), /admin@test|user2@test/);
  // Worker A gửi lại cùng transcript (chunkId khác) không sinh trùng vô hạn.
  const again = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn',
    stream: 'fb', chunkId: 'chunk-a-retry', text: transcript });
  assert.equal(again.json.made.length, 0);
  assert.equal(store.state.data['admin@test.vn'].fb.queue.length, 1);
  assert.ok(fbA && fbB);
});
test('postgres coordination: app_meta là bản ghi chung, blob_migration không bị saveDiff xoá', async () => {
  const { _dbTest } = await import('../api/db.js');
  const { state } = coordFixture();
  state.coordination.leases['999999|111111'] = { liveId: '999999', graphId: '111111', pageName: 'Page Một',
    ownerId: 'owner-a', ownerLabel: 'Tài khoản A', expiresAt: Date.now() + 60000 };
  const flat = _dbTest.flattenState(state);
  const meta = [...flat.values()].find(x => x.table === 'app_meta');
  assert.equal(meta.row.key, 'coordination');
  assert.equal(meta.row.value.leases['999999|111111'].graphId, '111111');
  assert.equal(_dbTest.stateCounts(state).coordinationLeases, 1);
  const rows = { app_meta: [
      { key: 'blob_migration', value: { migratedAt: 'x' }, version: 7 },
      { key: 'coordination', value: state.coordination, version: 3 },
    ], accounts: [], streams: [], pages: [], bank_comments: [], queue_items: [],
    transcripts: [], logs: [], rules: [], revoked_sessions: [], login_attempts: [] };
  const loaded = _dbTest.rowsToState(rows);
  assert.equal(loaded.state.coordination.leases['999999|111111'].graphId, '111111');
  assert.equal([...loaded.versions.values()].filter(x => x.table === 'app_meta').length, 1,
    'chỉ coordination vào baseline; blob_migration giữ nguyên ngoài diff');
});

test('coordination: transcript dài, 2 tài khoản/2 Page mỗi lượt 1 comment để không lặp Page liên tiếp', async () => {
  const { fbA, fbB, ctxA, ctxB } = coordFixture();
  const transcript = 'host nói ưu đãi hôm nay giảm giá, cách dùng mỗi ngày và ship về tỉnh mất mấy ngày vậy chị';
  const madeA = await T.genQueue(fbA, transcript, 'auto-stt', { count: 2, ...ctxA });
  const madeB = await T.genQueue(fbB, transcript, 'auto-stt', { count: 2, ...ctxB });
  assert.equal(madeA.length, 1); assert.equal(madeB.length, 1);
  assert.equal(madeA[0].pageId, null); assert.equal(madeB[0].pageId, null); assert.notEqual(madeA[0].suggestedPageId, madeB[0].suggestedPageId, 'Page dự kiến khác nhau, gán thật lúc dispatch');
  assert.equal(new Set([...madeA, ...madeB].map(x => T.textKey(x.text))).size, 2);
});

/* ----- điều phối TikTok: 2 tài khoản tool cùng live, pool username giống nhau ----- */
function tiktokCoordFixture(overA = {}, overB = {}) {
  const bank = () => [
    { id: 'tb1', text: 'câu kho tiktok một cho live này.', enabled: true, used: false },
    { id: 'tb2', text: 'câu kho tiktok hai khác hẳn câu một.', enabled: true, used: false },
    { id: 'tb3', text: 'câu kho tiktok ba hỏi thêm thông tin.', enabled: true, used: false },
    { id: 'tb4', text: 'câu kho tiktok bốn xin tư vấn kỹ hơn.', enabled: true, used: false },
  ];
  const pages = prefix => [
    mkPage({ id: prefix + 'p1', name: prefix === 'a' ? 'Tên hiển thị A1' : 'Tên khác B1',
      url: 'https://www.tiktok.com/@acc.one', username: 'acc.one', token: '', graphId: '' }),
    mkPage({ id: prefix + 'p2', name: prefix === 'a' ? 'Tên hiển thị A2' : 'Tên khác B2',
      url: 'https://www.tiktok.com/@acc.two?lang=vi', username: 'acc.two', token: '', graphId: '' }),
  ];
  const mkTikTok = (prefix, over) => Object.assign(T.streamDef('tiktok'), {
    runState: 'running', mode: 'dry_run', liveUrl: 'https://www.tiktok.com/@shop.live/live?is_from_webapp=1&sender_device=pc',
    bankRatio: 100, bank: bank(), pages: pages(prefix), spacingMin: 45, spacingMax: 45, hourlyLimit: 30, ...over,
  });
  const ttA = mkTikTok('a', overA);
  const ttB = mkTikTok('b', {
    liveUrl: 'https://www.tiktok.com/@SHOP.LIVE/live?share_id=khac&tt_from=copy_link', ...overB,
  });
  ttA.liveCoordKey = T.streamCoordinationKey(ttA);
  ttB.liveCoordKey = T.streamCoordinationKey(ttB);
  const state = { users: {}, revokedSessions: {}, loginAttempts: {},
    coordination: { leases: {}, transcripts: {}, revision: 0 },
    data: {
      'admin@test.vn': { fb: T.streamDef('facebook'), tiktok: ttA },
      'user2@test.vn': { fb: T.streamDef('facebook'), tiktok: ttB },
    } };
  return { state, ttA, ttB,
    ctxA: { coordination: { state, email: 'admin@test.vn' } },
    ctxB: { coordination: { state, email: 'user2@test.vn' } } };
}
test('tiktok coordination: chuẩn hoá khóa live/username, không khóa nhầm host lạ', () => {
  assert.equal(T.parseTikTokLiveKey('https://www.tiktok.com/@Shop.Live/live?is_from_webapp=1'),
    'tiktok:host:@shop.live');
  assert.equal(T.parseTikTokLiveKey('https://www.tiktok.com/@shop.live/live?share_id=abc'),
    'tiktok:host:@shop.live');
  assert.equal(T.parseTikTokLiveKey('https://vt.tiktok.com/ZSabc123/?share=1'),
    'tiktok:share:vt.tiktok.com:ZSabc123');
  assert.equal(T.parseTikTokLiveKey('https://www.tiktok.com/@shop/live?room_id=123456789&x=1'),
    'tiktok:room:123456789');
  assert.equal(T.parseTikTokLiveKey('https://www.tiktok.com/@shop/live', '987654321'),
    'tiktok:room:987654321');
  assert.equal(T.parseTikTokLiveKey('https://example.com/@shop/live'), '');
  assert.equal(T.parseTikTokLiveKey('https://www.tiktok.com/@shop'), '');
  assert.equal(T.tiktokUsername({ name: 'Tên hiển thị', url: 'https://www.tiktok.com/@Acc.One' }), 'acc.one');
  assert.equal(T.tiktokUsername({ name: '@Acc.Two' }), 'acc.two');
});
test('tiktok coordination: 2 tài khoản cùng live + pool giống nhau nhận username khác nhau', async () => {
  const { state, ttA, ttB, ctxA, ctxB } = tiktokCoordFixture();
  const transcript = 'host đang nói ưu đãi hôm nay và cách dùng sản phẩm này';
  const madeA = await T.genQueue(ttA, transcript, 'auto-stt', { count: 1, ...ctxA });
  const madeB = await T.genQueue(ttB, transcript, 'auto-stt', { count: 1, ...ctxB });
  assert.equal(madeA.length, 1); assert.equal(madeB.length, 1);
  assert.equal(madeA[0].pageId, null); assert.equal(madeB[0].pageId, null); assert.notEqual(madeA[0].suggestedPageId, madeB[0].suggestedPageId, 'tài khoản dự kiến khác nhau, gán thật lúc claim');
  assert.notEqual(T.textKey(madeA[0].text), T.textKey(madeB[0].text));
  assert.ok(madeB[0].scheduledAt - madeA[0].scheduledAt >= 45000, 'rate toàn cục TikTok không nhân đôi');
  const status = T.coordinationStatus(T.coordinationContext(ttB, ctxB));
  assert.equal(status.platform, 'tiktok');
  assert.equal(status.participants, 2);
  assert.deepEqual(status.leases, [], 'pending TikTok không giữ lease tài khoản');
  assert.doesNotMatch(JSON.stringify(status), /admin@test|user2@test|session|password/i);
  assert.equal((await T.genQueue(ttA, transcript, 'auto-stt', { count: 1, ...ctxA })).length, 0,
    'worker lặp transcript cho chính tài khoản A bị SKIP');
  assert.ok(state.coordination.revision >= 2);
});
test('tiktok coordination: transcript dài, 2 tài khoản/2 username mỗi lượt 1 comment để không lặp liên tiếp', async () => {
  const { ttA, ttB, ctxA, ctxB } = tiktokCoordFixture();
  const transcript = 'host nói ưu đãi hôm nay giảm giá, cách dùng mỗi ngày và ship về tỉnh mất mấy ngày vậy chị';
  const madeA = await T.genQueue(ttA, transcript, 'auto-stt', { count: 2, ...ctxA });
  const madeB = await T.genQueue(ttB, transcript, 'auto-stt', { count: 2, ...ctxB });
  assert.equal(madeA.length, 1); assert.equal(madeB.length, 1);
  assert.notEqual(madeA[0].suggestedPageId, madeB[0].suggestedPageId);
  assert.equal(new Set([...madeA, ...madeB].map(x => T.textKey(x.text))).size, 2);
});
test('tiktok coordination claim: trùng username gán lại, hết đích hoãn, lease hết hạn/dừng nhả', () => {
  const { ttA, ttB, ctxA, ctxB } = tiktokCoordFixture({ spacingMin: 5 }, { spacingMin: 5 });
  T.reserveCoordinationPage(T.coordinationContext(ttA, ctxA), ttA.pages[0]);
  const item = mkItem({ id: 'tqb1', pageId: 'bp1', pageName: ttB.pages[0].name,
    text: 'câu tiktok của tài khoản hai.' });
  ttB.queue = [item];
  const claim = T.claimTikTokJob(ttB, ctxB);
  assert.equal(claim.items.length, 1);
  assert.equal(item.pageId, 'bp2');
  assert.equal(item.coordination.username, 'acc.two');
  assert.ok(item.claimId && item.idempotencyKey);

  const only = tiktokCoordFixture({}, { pages: [mkPage({ id: 'bp1', name: 'Tên B1',
    url: 'https://www.tiktok.com/@acc.one', username: 'acc.one', token: '', graphId: '' })] });
  T.reserveCoordinationPage(T.coordinationContext(only.ttA, only.ctxA), only.ttA.pages[0]);
  const blocked = mkItem({ id: 'tqb2', pageId: 'bp1', pageName: 'Tên B1',
    text: 'câu tiktok bị hoãn vì trùng username.' });
  only.ttB.queue = [blocked];
  assert.equal(T.claimTikTokJob(only.ttB, only.ctxB).items.length, 0);
  assert.equal(blocked.status, 'pending');
  assert.match(blocked.error, /đang được tài khoản tool khác giữ/);
  assert.equal(T.releaseCoordinationForAccount(only.state, 'admin@test.vn',
    T.streamCoordinationKey(only.ttA), 'tiktok'), 1, 'dừng tài khoản A nhả username');
  assert.equal(T.coordinationStatus(T.coordinationContext(only.ttB, only.ctxB)).leases.length, 0);
  T.reserveCoordinationPage(T.coordinationContext(only.ttA, only.ctxA), only.ttA.pages[0],
    { expiresAt: Date.now() - 1000 });
  assert.equal(T.pruneCoordination(only.state), true);
  assert.equal(Object.keys(only.state.coordination.leases).length, 0);
});
test('tiktok coordination claim: chống trùng nội dung, giãn và trần giờ toàn cục', () => {
  const dup = tiktokCoordFixture();
  dup.ttA.queue = [mkItem({ id: 'tqa-dup', pageId: 'ap1', text: 'câu trùng tiktok giữa hai tài khoản.',
    status: 'sent', sentAt: Date.now() - 10 * 60e3, sentMode: 'eaa_live', createdAt: Date.now() - 11 * 60e3 })];
  const dupItem = mkItem({ id: 'tqb-dup', pageId: 'bp2', pageName: dup.ttB.pages[1].name,
    text: 'cau trung tiktok giua hai tai khoan' });
  dup.ttB.queue = [dupItem];
  assert.equal(T.claimTikTokJob(dup.ttB, dup.ctxB).items.length, 0);
  assert.equal(dupItem.status, 'cancelled'); assert.match(dupItem.error, /Chống lặp|Trùng nội dung/);

  const rate = tiktokCoordFixture();
  rate.ttA.queue = [mkItem({ id: 'tqa-rate', pageId: 'ap1', text: 'câu tiktok vừa gửi của tài khoản một.',
    status: 'sent', sentAt: Date.now() - 1000, sentMode: 'eaa_live' })];
  const rateItem = mkItem({ id: 'tqb-rate', pageId: 'bp2', pageName: rate.ttB.pages[1].name,
    text: 'đặt lịch cuối tuần còn suất không.' });
  rate.ttB.queue = [rateItem];
  assert.equal(T.claimTikTokJob(rate.ttB, rate.ctxB).items.length, 0);
  assert.match(rateItem.error, /giãn cách toàn cục 45s/);
  assert.ok(rateItem.retryAt > Date.now() + 40000);

  const hourly = tiktokCoordFixture({ hourlyLimit: 1 }, { hourlyLimit: 1 });
  hourly.ttA.queue = [mkItem({ id: 'tqa-hour', pageId: 'ap1', text: 'câu tiktok đã gửi trong giờ này.',
    status: 'sent', sentAt: Date.now() - 10 * 60e3, sentMode: 'eaa_live' })];
  const hourItem = mkItem({ id: 'tqb-hour', pageId: 'bp2', pageName: hourly.ttB.pages[1].name,
    text: 'đặt lịch cuối tuần còn suất không.' });
  hourly.ttB.queue = [hourItem];
  assert.equal(T.claimTikTokJob(hourly.ttB, hourly.ctxB).items.length, 0);
  assert.match(hourItem.error, /giới hạn toàn cục 1\/giờ/);
});
test('tiktok coordination handler: hai worker cùng transcript/poll khác username, dry-run không gửi thật', async () => {
  const { state } = tiktokCoordFixture({ spacingMin: 5, spacingMax: 5 }, { spacingMin: 5, spacingMax: 5 });
  const store = freshStore(state);
  const transcript = 'host đang giới thiệu ưu đãi và hướng dẫn cách dùng hôm nay';
  const a = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn',
    stream: 'tiktok', chunkId: 'tt-chunk-a', text: transcript });
  const b = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'user2@test.vn',
    stream: 'tiktok', chunkId: 'tt-chunk-b', text: transcript });
  assert.equal(a.code, 200, JSON.stringify(a.json)); assert.equal(b.code, 200, JSON.stringify(b.json));
  assert.equal(a.json.made.length, 1); assert.equal(b.json.made.length, 1);
  const qa = store.state.data['admin@test.vn'].tiktok.queue[0];
  const qb = store.state.data['user2@test.vn'].tiktok.queue[0];
  assert.equal(qa.pageId, null); assert.equal(qb.pageId, null); assert.notEqual(qa.suggestedPageId, qb.suggestedPageId);
  assert.notEqual(T.textKey(qa.text), T.textKey(qb.text));
  assert.equal(b.json.config.coordination.leases.length, 0, 'pending không giữ lease Page/tài khoản');
  assert.doesNotMatch(JSON.stringify(b.json.config.coordination), /admin@test|user2@test/);
  const again = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn',
    stream: 'tiktok', chunkId: 'tt-chunk-a-retry', text: transcript });
  assert.equal(again.json.made.length, 0, 'worker A lặp transcript không sinh trùng');

  // Ép hai job tới giờ để kiểm tra claim đồng thời theo thứ tự poll.
  for (const email of ['admin@test.vn', 'user2@test.vn']) {
    const q = store.state.data[email].tiktok.queue[0];
    q.scheduledAt = Date.now() - 1000; q.retryAt = 0;
  }
  const pollA = await call({ action: 'workerPoll', key: 'worker-secret', email: 'admin@test.vn', stream: 'tiktok' });
  assert.equal(pollA.json.dryRun, true, 'web dry-run là chốt không gửi thật');
  assert.equal(pollA.json.items.length, 1);
  const pollBBlocked = await call({ action: 'workerPoll', key: 'worker-secret', email: 'user2@test.vn', stream: 'tiktok' });
  assert.equal(pollBBlocked.json.items.length, 0, 'giãn toàn cục chặn worker B claim ngay sau A');
  const gotA = pollA.json.items[0];
  const ackA = await call({ action: 'workerAck', key: 'worker-secret', email: 'admin@test.vn',
    stream: 'tiktok', id: gotA.id, claimId: gotA.claimId, ok: false, status: 'needs_review',
    error: 'đã bấm gửi chưa kiểm chứng được' });
  assert.equal(ackA.json.status, 'needs_review');
  const qbAfter = store.state.data['user2@test.vn'].tiktok.queue[0];
  qbAfter.scheduledAt = Date.now() - 1000; qbAfter.retryAt = 0;
  store.state.data['admin@test.vn'].tiktok.queue[0].failedAt = Date.now() - 10000;
  const pollB = await call({ action: 'workerPoll', key: 'worker-secret', email: 'user2@test.vn', stream: 'tiktok' });
  assert.equal(pollB.json.items.length, 1);
  assert.notEqual(pollB.json.items[0].username, gotA.username);
  assert.ok(pollB.json.items[0].claimId && pollB.json.items[0].idempotencyKey);
});
test('tiktok coordination ack: profile hết đăng nhập tắt đích, nhả lease, job gán lại', async () => {
  const { state, ttB } = tiktokCoordFixture({ spacingMin: 5 }, { spacingMin: 5 });
  ttB.queue = [mkItem({ id: 'tt-login', pageId: 'bp1', pageName: ttB.pages[0].name,
    text: 'câu chờ profile tiktok đăng nhập lại.' })];
  const store = freshStore(state);
  const poll = await call({ action: 'workerPoll', key: 'worker-secret', email: 'user2@test.vn', stream: 'tiktok' });
  const got = poll.json.items[0]; assert.equal(got.username, 'acc.one');
  const ack = await call({ action: 'workerAck', key: 'worker-secret', email: 'user2@test.vn',
    stream: 'tiktok', id: got.id, claimId: got.claimId, ok: false,
    error: 'Profile chưa đăng nhập TikTok hoặc phiên hết hạn' });
  assert.equal(ack.json.status, 'pending');
  assert.equal(ack.json.reassigned, true);
  const saved = store.state.data['user2@test.vn'].tiktok;
  assert.equal(saved.pages.find(p => p.id === 'bp1').enabled, false);
  assert.equal(saved.queue[0].pageId, null);
  assert.equal(saved.queue[0].attempts, 0, 'lỗi profile không đốt attempts của comment');
  assert.ok(!ack.json.coordination.leases.some(x => x.username === 'acc.one' && x.ownerLabel === 'Tài khoản B'),
    'lease acc.one của tài khoản B đã nhả');
  saved.queue[0].scheduledAt = Date.now() - 1000; saved.queue[0].retryAt = 0;
  const poll2 = await call({ action: 'workerPoll', key: 'worker-secret', email: 'user2@test.vn', stream: 'tiktok' });
  assert.equal(poll2.json.items[0].username, 'acc.two', 'job được gán username khác');
});
test('tiktok coordination handler: saveSession cùng khóa live, đổi live nhả lease; addPage chống trùng username', async () => {
  const { state } = tiktokCoordFixture();
  const store = freshStore(state);
  const cookie = await login();
  let r = await call({ action: 'saveSession', stream: 'tiktok',
    liveUrl: 'https://www.tiktok.com/@shop.live/live?tt_from=copy_link' }, { cookie });
  assert.equal(r.json.liveCoordKey, 'tiktok:host:@shop.live');
  assert.equal(r.json.tiktok.coordination.participants, 2);
  r = await call({ action: 'addPage', stream: 'tiktok', name: 'Tên hiển thị khác',
    url: 'https://www.tiktok.com/@acc.one' }, { cookie });
  assert.equal(r.code, 400); assert.match(r.json.error, /đã có trong tool/);
  // Tạo lease của admin rồi đổi live: lease live cũ phải nhả, pending cũ huỷ.
  const ttA = store.state.data['admin@test.vn'].tiktok;
  const ctxA = { coordination: { state: store.state, email: 'admin@test.vn' } };
  T.reserveCoordinationPage(T.coordinationContext(ttA, ctxA), ttA.pages[0]);
  ttA.queue = [mkItem({ id: 'tt-old-live', pageId: 'ap1', pageName: ttA.pages[0].name })];
  r = await call({ action: 'saveSession', stream: 'tiktok',
    liveUrl: 'https://www.tiktok.com/@other.shop/live' }, { cookie });
  assert.equal(r.json.liveCoordKey, 'tiktok:host:@other.shop');
  assert.ok(r.json.tiktok.queue.every(q => q.status !== 'pending'));
  assert.ok(!Object.values(store.state.coordination.leases)
    .some(x => x.liveKey === 'tiktok:host:@shop.live' && x.ownerLabel === 'Tài khoản A'));
});

/* ----- regression 24/12: CTA-only + phong cách comment ----- */
test('24/12: transcript CTA-only SKIP, kem dưỡng có nội dung vẫn sinh', async () => {
  const kem = 'Nếu mình muốn tối ưu hiệu quả hơn thì mình sẽ kẹp thêm một bước kem dưỡng ở cuối cùng, nó sẽ làm cái lớp để hỗ trợ.';
  const cta1 = 'Còn chị nào cần inbox tư vấn, cần inbox hỗ trợ gì thêm không các chị ơi, comment liền cho phiên live giùm em nha để em tư vấn hỗ trợ thêm cho mình luôn nha.';
  const cta2 = 'Mình còn lăn tăn thắc mắc gì nữa không nè, có cần inbox tư vấn hay hỗ trợ gì thêm không?';
  assert.equal(T.analyzeHostTranscript(kem).shouldSkip, false);
  assert.equal(T.analyzeHostTranscript(cta1).shouldSkip, true);
  assert.equal(T.analyzeHostTranscript(cta2).shouldSkip, true);
  assert.equal(T.transcriptCommentCount(cta1, 2), 0);
  assert.equal(T.validateAiComments({ comments: ['kẹp thêm kem dưỡng ở cuối là sao cj.'] },
    { text: kem, count: 1, page: mkPage() }).ok, true);
  for (const bad of ['can inbox ho tro la sao cj.', 'co can inbox ho tro la sao cj.']) {
    assert.equal(T.isCtaNonsenseComment(bad), true, bad);
    assert.equal(T.validateAiComments({ comments: [bad] },
      { text: cta1, count: 1, page: mkPage() }).ok, false, bad);
  }
  assert.equal(T.isNearDuplicateText('can inbox ho tro la sao cj.',
    'co can inbox ho tro la sao cj.'), true, 'gần trùng ý chỉ khác co/can');
  const st = mkStream({ pages: [mkPage()], bankRatio: 100,
    bank: [{ id: 'b-cta', text: 'rejuran lam may buoi vay c.', enabled: true, used: false }] });
  assert.equal((await T.genQueue(st, cta1, 'paste', { count: 2 })).length, 0,
    'CTA-only SKIP cả khi kho 100%');
  assert.equal((await T.genQueue(st, cta2, 'paste', { count: 2 })).length, 0);
  st.bankRatio = 0;
  const made = await T.genQueue(st, kem, 'paste', { count: 1 });
  assert.equal(made.length, 1);
  assert.match(made[0].text, /kem duong|kem dưỡng/);
  assert.ok(T.hasTeencode(made[0].text), made[0].text);
});
test('24/12: CTA + ngữ cảnh dịch vụ hỏi đúng dịch vụ, AI lặp CTA thì repair 1 lần', async () => {
  const context = 'Rejuran healer hôm nay combo 3 buổi cho da yếu sau peel, giá ưu đãi trong live.';
  const cta = 'Còn ai cần inbox tư vấn hay hỗ trợ thêm không các chị ơi?';
  const analysis = T.analyzeHostTranscript(cta, [context]);
  assert.equal(analysis.ctaOnly, true);
  assert.equal(analysis.shouldSkip, false);
  assert.equal(analysis.contextText, context);
  const st = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0,
    geminiApiKey: T.encryptToken('AIzaSyDUMMYDUMMYDUMMYDUMMYDUMMY1234'),
    geminiModel: 'gemini-3.5-flash-lite' });
  let calls = 0; const prompts = [];
  T.setFetch(async (url, opts) => {
    calls++;
    prompts.push(JSON.parse(opts.body).contents[0].parts[0].text);
    return geminiResponse(calls === 1
      ? ['can inbox ho tro la sao cj.']
      : ['da e yeu sau peel, rejuran lam may buoi thi on vay cj.']);
  });
  const made = await T.genQueue(st, cta, 'auto-stt', { count: 2, recentTranscripts: [context] });
  T.setFetch(null);
  assert.equal(calls, 2, 'output CTA bị validator chặn rồi repair đúng 1 lần');
  assert.equal(made.length, 1, 'CTA + ngữ cảnh chỉ sinh 1');
  assert.equal(made[0].generationSource, 'ai-host');
  assert.match(made[0].text, /rejuran/);
  assert.doesNotMatch(made[0].text, /inbox|ho tro|hỗ trợ/);
  assert.match(prompts[0], /hiểu biết thấp VỀ DỊCH VỤ/);
  assert.match(prompts[0], /không hỏi tào lao thao tác ai cũng biết/);
  assert.match(prompts[1], /Output trước bị loại/);
});
test('24/12: Gemini lặp CTA cả repair thì fallback dịch vụ, không generic', async () => {
  const context = 'Phun xăm mày hôm nay combo ưu đãi, dặm lại và bảo hành trong liệu trình.';
  const cta = 'Nhanh tay comment hoặc inbox để được hỗ trợ thêm nha mọi người.';
  const st = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0,
    geminiApiKey: T.encryptToken('AIzaSyDUMMYDUMMYDUMMYDUMMYDUMMY1234'),
    geminiModel: 'gemini-3.5-flash-lite' });
  let calls = 0;
  T.setFetch(async () => { calls++; return geminiResponse(['co can inbox ho tro la sao cj.']); });
  const made = await T.genQueue(st, cta, 'auto-stt', { count: 2, recentTranscripts: [context] });
  T.setFetch(null);
  assert.equal(calls, 2);
  assert.equal(made.length, 1);
  assert.equal(made[0].generationSource, 'fallback-host');
  assert.match(made[0].text, /phun xam|phun xăm/);
  assert.equal(T.isCtaNonsenseComment(made[0].text), false);
});
test('24/12 phong cách: prompt/validator đa dạng cấu trúc, xưng hô, teencode, trải nghiệm', () => {
  const prompt = T.buildGeminiPrompt({
    text: 'Phun xăm mày combo hôm nay ưu đãi, bao lâu bong và dặm lại có mất phí không.',
    count: 2, pages: [mkPage({ personaVoice: 'chi-35' })],
    page: mkPage({ personaVoice: 'chi-35' }),
    recentComments: ['may combo nay nhieu v.'],
  });
  for (const phrase of ['mỗi comment khác nhau về cách mở/cách hỏi', 'xưng “chị”, gọi host “em”',
    'KHÓA VAI XƯNG HÔ', 'khoảng 1 lần/lô',
    'không trộn persona Page khác', 'mỗi Page giữ một cặp xưng hô cố định',
    'hỏi giá/ưu đãi tối đa 1 trong 5']) assert.match(prompt, new RegExp(phrase.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')), phrase);
  const page = mkPage({ personaVoice: 'chi-35' });
  const good = T.validateAiComments({ comments: [
    'mày chị thưa vs trổ đỏ, combo này hợp trường hợp của chị k em.',
    'trước chị làm chỗ khác bị trổ xanh, đang ngó phun xăm bên em nè.',
  ] }, { text: 'Phun xăm mày combo hôm nay ưu đãi, sửa mày trổ đỏ và dặm lại.', count: 2, page });
  assert.equal(good.ok, true, JSON.stringify(good));
  assert.ok(good.comments.every(c => T.hasTeencode(c) && !/\p{Lu}/u.test(c) && c.endsWith('.')));
  assert.equal(T.isNearDuplicateText('rejuran la sao cj.', 'peel la sao cj.'), true,
    'trùng cấu trúc là sao bị chặn');
  assert.equal(T.isNearDuplicateText('may combo nay nhieu v.',
    'gia combo moi hom nay bao nhieu v.'), false, 'cùng hỏi giá khác cấu trúc vẫn được');
  assert.equal(T.isNearDuplicateText('may combo nay nhieu v.',
    'co gia cho hoc sinh sinh vien k.'), false);
  const noTeencode = T.validateAiComments({ comments: ['Phun xăm mày bao lâu thì bong vậy chị.'] },
    { text: 'Phun xăm mày bao lâu bong.', count: 1, page: mkPage() });
  assert.equal(noTeencode.ok, true, 'normalize tự đưa comment về viết thường + teencode');
  assert.ok(T.hasTeencode(noTeencode.comments[0]) && !/\p{Lu}/u.test(noTeencode.comments[0]));
  const praise = T.validateAiComments({ comments: ['host dep qua cj oi.'] },
    { text: 'Host giới thiệu phun xăm mày combo ưu đãi.', count: 1, page: mkPage() });
  assert.equal(praise.ok, false);
  assert.match(praise.error, /khen rỗng/);
});

test('24/12 viết tắt: bổ sung từ hay dùng nhưng chỉ 1–3 tắt nhẹ/comment', () => {
  const prompt = T.buildGeminiPrompt({
    text: 'Phun xăm mày combo hôm nay khuyến mãi cho học sinh sinh viên, dặm lại có mất phí không.',
    count: 1, pages: [mkPage({ personaVoice: 'sinh-vien' })],
    page: mkPage({ personaVoice: 'sinh-vien' }),
  });
  for (const phrase of ['không dùng teencode quá nhiều vì nhìn giả',
    'chỉ khoảng 1–3 viết tắt/teencode nhẹ', 'không bỏ dấu toàn câu theo mặc định',
    'cj/c = chị', 'mk/m = mình', 'bnhieu/bn = bao nhiêu', 'ib = inbox/nhắn tin',
    'tv = tư vấn', 'dv = dịch vụ', 'km = khuyến mãi', 'hs = học sinh',
    'sv = sinh viên', 'trc = trước', 'hnay = hôm nay', 'lun = luôn',
    'thui = thôi', 'nha/nè/á/ơi']) assert.match(prompt, new RegExp(phrase.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')), phrase);

  const natural = [
    'mày em thưa vs trổ đỏ, combo này chị sửa đc k.',
    'da em hay mụn ẩn, dịch vụ này hs sv có khuyến mãi gì k chị.',
    'môi em khô tróc vảy quanh năm, phun môi hôm nay còn km k chị.',
    'chị 35t sợ đậm quá, làm xong bao lâu bong v em.',
  ];
  for (const comment of natural) {
    const density = T.teencodeDensity(comment);
    assert.equal(density.tooDense, false, comment + ' ' + JSON.stringify(density));
    assert.ok(density.abbreviationCount >= 1 && density.abbreviationCount <= 3, comment);
  }
  const good = T.validateAiComments({ comments: [natural[1]] }, {
    text: 'Dịch vụ trị mụn ẩn hôm nay khuyến mãi cho học sinh sinh viên.',
    count: 1, page: mkPage({ personaVoice: 'sinh-vien' }),
  });
  assert.equal(good.ok, true, JSON.stringify(good));

  const dense = [
    'lm s het z cj oi e khog biet dv nay nhiu tien.',
    'mk muon ib tv dv km hs sv hnay lun ak.',
    'may e thua vs tro do combo nay cj sua dc khog z.',
  ];
  for (const comment of dense) {
    assert.equal(T.teencodeDensity(comment).tooDense, true, comment);
    const bad = T.validateAiComments({ comments: [comment] }, {
      text: 'Phun xăm mày combo hôm nay khuyến mãi, sửa mày trổ đỏ và tư vấn dịch vụ.',
      count: 1, page: mkPage(),
    });
    assert.equal(bad.ok, false, comment);
    assert.match(bad.error, /teencode quá dày|lộn xưng hô/);
  }

  // Normalize/fallback không tự biến câu gần đúng chính tả thành bỏ dấu toàn câu.
  const normalized = T.normalize(
    'Chị ơi mày em thưa với trổ đỏ, combo hôm nay chị sửa được không vậy?',
    mkStream(), mkPage({ id: 'page-light', graphId: '222222222', personaVoice: 'chi-35' }));
  assert.equal(T.teencodeDensity(normalized).tooDense, false, normalized);
  assert.ok(T.teencodeDensity(normalized).abbreviationCount <= 3, normalized);
  assert.match(normalized, /mày|trổ|đỏ|hôm nay|chị/);
});
test('24/12 viết tắt: AI teencode dày thì repair, vẫn dày thì fallback tự nhiên', async () => {
  const st = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0,
    geminiApiKey: T.encryptToken('AIzaSyDUMMYDUMMYDUMMYDUMMYDUMMY1234'),
    geminiModel: 'gemini-3.5-flash-lite' });
  let calls = 0;
  T.setFetch(async () => {
    calls++;
    return geminiResponse(calls === 1
      ? ['lm s het z cj oi e khog biet phun xam nay nhiu tien.']
      : ['mày em thưa vs trổ đỏ, phun xăm combo này chị sửa đc k.']);
  });
  const made = await T.genQueue(st,
    'Phun xăm mày combo hôm nay ưu đãi, sửa mày trổ đỏ và dặm lại.',
    'paste', { count: 1 });
  T.setFetch(null);
  assert.equal(calls, 2, 'teencode dày bị validator chặn rồi repair đúng 1 lần');
  assert.equal(made[0].generationSource, 'ai-host');
  assert.equal(T.teencodeDensity(made[0].text).tooDense, false, made[0].text);

  const st2 = mkStream({ pages: [mkPage()], bank: [], bankRatio: 0,
    geminiApiKey: T.encryptToken('AIzaSyDUMMYDUMMYDUMMYDUMMYDUMMY1234'),
    geminiModel: 'gemini-3.5-flash-lite' });
  T.setFetch(async () => geminiResponse(['lm s het z cj oi e khog biet phun xam nay nhiu tien.']));
  const fallback = await T.genQueue(st2,
    'Phun xăm mày combo hôm nay ưu đãi, sửa mày trổ đỏ và dặm lại.',
    'paste', { count: 1 });
  T.setFetch(null);
  assert.equal(fallback[0].generationSource, 'fallback-host');
  assert.equal(T.teencodeDensity(fallback[0].text).tooDense, false, fallback[0].text);
});


/* ----- đổi mật khẩu + admin OTP/CRUD/version ----- */
test('admin OTP: sai, dùng lại và hết hạn đều bị chặn; đúng mới có session admin', async () => {
  const store = freshStore();
  let r = await call({ action: 'login', email: 'admin@test.vn', password: 'matkhau1' });
  assert.equal(r.json.otpRequired, true);
  assert.equal(r.headers['Set-Cookie'], undefined);
  const challengeId = r.json.challengeId;
  const otp = lastOtp;
  assert.match(otp, /^\d{6}$/);
  assert.doesNotMatch(JSON.stringify(store.state), new RegExp(otp));
  r = await call({ action: 'adminOtpVerify', email: 'admin@test.vn', challengeId, otp: otp === '000000' ? '000001' : '000000' });
  assert.equal(r.code, 403);
  r = await call({ action: 'adminOtpVerify', email: 'admin@test.vn', challengeId, otp });
  assert.equal(r.code, 200);
  const cookie = r.headers['Set-Cookie'].split(';')[0];
  r = await call({ action: 'adminOtpVerify', email: 'admin@test.vn', challengeId, otp });
  assert.equal(r.code, 403, 'OTP dùng lại phải bị chặn');
  r = await call({ action: 'adminOverview' }, { cookie });
  assert.equal(r.code, 200);
  assert.doesNotMatch(JSON.stringify(r.json), /scrypt\$|EAAtoken|geminiApiKey/);
  // Hết hạn
  r = await call({ action: 'login', email: 'admin@test.vn', password: 'matkhau1' });
  const expiredChallenge = r.json.challengeId;
  store.state.adminOtp['admin@test.vn'].exp = Date.now() - 1;
  // freshStore load clone nên sửa trực tiếp không vào state server; tạo state hết hạn qua store mới
  const expiredState = structuredClone(store.state);
  expiredState.adminOtp['admin@test.vn'].exp = Date.now() - 1;
  freshStore(expiredState);
  r = await call({ action: 'adminOtpVerify', email: 'admin@test.vn', challengeId: expiredChallenge, otp: lastOtp });
  assert.equal(r.code, 403);
});

test('user thường không vào API admin; đổi mật khẩu revoke session cũ', async () => {
  freshStore();
  const userCookie = await login('userpass1', 'user2@test.vn');
  let r = await call({ action: 'adminOverview' }, { cookie: userCookie });
  assert.equal(r.code, 403);
  r = await call({ action: 'changePassword', currentPassword: 'sai', newPassword: 'newpass123', confirmPassword: 'newpass123' }, { cookie: userCookie });
  assert.equal(r.code, 403);
  r = await call({ action: 'changePassword', currentPassword: 'userpass1', newPassword: 'newpass123', confirmPassword: 'newpass123' }, { cookie: userCookie });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  const newCookie = r.headers['Set-Cookie'].split(';')[0];
  r = await call(undefined, { cookie: userCookie, method: 'GET' });
  assert.equal(r.json.authed, false, 'session cũ phải bị revoke');
  r = await call(undefined, { cookie: newCookie, method: 'GET' });
  assert.equal(r.json.authed, true);
  r = await call({ action: 'login', email: 'user2@test.vn', password: 'userpass1' });
  assert.equal(r.code, 403);
  r = await call({ action: 'login', email: 'user2@test.vn', password: 'newpass123' });
  assert.equal(r.code, 200);
});

test('admin CRUD tài khoản/nội dung, audit và khôi phục version không lộ secret', async () => {
  const store = freshStore();
  const adminCookie = await login();
  let r = await call({ action: 'adminCreateAccount', targetEmail: 'new@test.vn', password: 'temppass123', role: 'user' }, { cookie: adminCookie });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.ok(r.json.admin.accounts.some(a => a.email === 'new@test.vn'));
  r = await call({ action: 'adminSaveStream', targetEmail: 'new@test.vn', stream: 'fb', settings: { bankRatio: 25, geminiModel: 'gemini-3.5-flash-lite', geminiApiKey: 'secret-key-1234', rules: [{ id: 'r1', fromText: 'không', toVariants: ['ko'] }] } }, { cookie: adminCookie });
  assert.equal(r.code, 200);
  assert.doesNotMatch(JSON.stringify(r.json), /secret-key-1234/);
  r = await call({ action: 'adminBankAction', targetEmail: 'new@test.vn', stream: 'fb', op: 'add', text: 'câu kho admin.' }, { cookie: adminCookie });
  assert.equal(r.code, 200);
  const versionId = r.json.admin.versions[0].id;
  r = await call({ action: 'adminVersionDetail', id: versionId }, { cookie: adminCookie });
  assert.equal(r.code, 200);
  assert.doesNotMatch(JSON.stringify(r.json), /secret-key-1234|scrypt\$/);
  r = await call({ action: 'adminRestoreVersion', id: versionId }, { cookie: adminCookie });
  assert.equal(r.code, 200);
  assert.ok(r.json.admin.versions.length >= 2, 'khôi phục phải tạo version mới, không xóa lịch sử');
  assert.ok(r.json.admin.audit.some(x => x.action === 'create_account'));
  assert.ok(r.json.admin.audit.some(x => x.action === 'restore_version'));
  r = await call({ action: 'adminUpdateAccount', targetEmail: 'new@test.vn', role: 'user', disabled: true }, { cookie: adminCookie });
  assert.equal(r.code, 200);
  r = await call({ action: 'login', email: 'new@test.vn', password: 'temppass123' });
  assert.equal(r.code, 403, 'tài khoản khóa không đăng nhập được');
  assert.doesNotMatch(JSON.stringify(store.state.adminVersions), /secret-key-1234|temppass123/);
});

test('admin passwordless OTP + quên mật khẩu; user thường không OTP; không lộ email tồn tại', async () => {
  const store = freshStore();
  const adminCookie = await login(); // tạo hash admin bằng mật khẩu + OTP
  // Email không tồn tại và email admin nhận cùng dạng phản hồi generic
  let unknown = await call({ action: 'adminPasswordlessRequest', email: 'khongco@test.vn' });
  assert.equal(unknown.code, 200);
  assert.equal(unknown.json.ok, true);
  assert.ok(unknown.json.challengeId);
  let r = await call({ action: 'adminPasswordlessRequest', email: 'admin@test.vn' });
  assert.equal(r.code, 200);
  assert.deepEqual(Object.keys(r.json).sort(), Object.keys(unknown.json).sort());
  const otp = lastOtp;
  assert.match(otp, /^\d{6}$/);
  assert.doesNotMatch(JSON.stringify(store.state), new RegExp(otp));
  const challengeId = r.json.challengeId;
  r = await call({ action: 'adminOtpVerify', email: 'admin@test.vn', challengeId, otp: otp === '000000' ? '000001' : '000000' });
  assert.equal(r.code, 403);
  r = await call({ action: 'adminOtpVerify', email: 'admin@test.vn', challengeId, otp });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  const passwordlessCookie = r.headers['Set-Cookie'].split(';')[0];
  r = await call({ action: 'adminOverview' }, { cookie: passwordlessCookie });
  assert.equal(r.code, 200);
  r = await call({ action: 'adminOtpVerify', email: 'admin@test.vn', challengeId, otp });
  assert.equal(r.code, 403, 'OTP passwordless dùng lại phải bị chặn');
  assert.ok(store.state.adminAudit.some(x => x.action === 'email_otp_login' && x.detail.includes('passwordless')));

  // Quên mật khẩu: generic cho email lạ, OTP đúng đặt pass mới + revoke session cũ
  unknown = await call({ action: 'forgotPasswordRequest', email: 'khongco@test.vn' });
  r = await call({ action: 'forgotPasswordRequest', email: 'admin@test.vn' });
  assert.equal(r.code, 200);
  assert.deepEqual(Object.keys(r.json).sort(), Object.keys(unknown.json).sort());
  const resetOtp = lastOtp;
  const resetChallenge = r.json.challengeId;
  assert.doesNotMatch(JSON.stringify(store.state), new RegExp(resetOtp));
  r = await call({ action: 'forgotPasswordReset', email: 'admin@test.vn', challengeId: resetChallenge, otp: resetOtp === '000000' ? '000001' : '000000', newPassword: 'resetpass123', confirmPassword: 'resetpass123' });
  assert.equal(r.code, 403);
  r = await call({ action: 'forgotPasswordReset', email: 'admin@test.vn', challengeId: resetChallenge, otp: resetOtp, newPassword: 'resetpass123', confirmPassword: 'resetpass123' });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  r = await call({ action: 'forgotPasswordReset', email: 'admin@test.vn', challengeId: resetChallenge, otp: resetOtp, newPassword: 'resetpass456', confirmPassword: 'resetpass456' });
  assert.equal(r.code, 403, 'OTP reset dùng lại phải bị chặn');
  r = await call(undefined, { cookie: adminCookie, method: 'GET' });
  assert.equal(r.json.authed, false, 'reset phải revoke session cũ');
  r = await call(undefined, { cookie: passwordlessCookie, method: 'GET' });
  assert.equal(r.json.authed, false);
  assert.ok(store.state.adminAudit.some(x => x.action === 'password_reset_email_otp'));
  // Mật khẩu cũ sai, mật khẩu mới vào bước OTP admin
  r = await call({ action: 'login', email: 'admin@test.vn', password: 'matkhau1' });
  assert.equal(r.code, 403);
  r = await call({ action: 'login', email: 'admin@test.vn', password: 'resetpass123' });
  assert.equal(r.code, 200);
  assert.equal(r.json.otpRequired, true);
  // User thường lựa chọn 1: email + mật khẩu, không OTP
  r = await call({ action: 'login', email: 'user2@test.vn', password: 'userpass1' });
  assert.equal(r.code, 200);
  assert.equal(r.json.otpRequired, undefined);
  assert.ok(r.headers['Set-Cookie']);
  // User thường lựa chọn 2: email + OTP, khỏi mật khẩu; vẫn không vào admin
  r = await call({ action: 'emailOtpLoginRequest', email: 'user2@test.vn' });
  assert.equal(r.code, 200);
  const userOtp = lastOtp;
  r = await call({ action: 'adminOtpVerify', email: 'user2@test.vn', challengeId: r.json.challengeId, otp: userOtp });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  const userOtpCookie = r.headers['Set-Cookie'].split(';')[0];
  r = await call(undefined, { cookie: userOtpCookie, method: 'GET' });
  assert.equal(r.json.authed, true);
  assert.equal(r.json.role, 'user');
  r = await call({ action: 'adminOverview' }, { cookie: userOtpCookie });
  assert.equal(r.code, 403);
});

test('ADMIN_EMAIL không bị role user cũ trong DB hạ quyền; lỗi mail audit an toàn', async () => {
  assert.equal(T.accountRole({ users: { 'admin@test.vn': { role: 'user' } } }, 'admin@test.vn'), 'admin');
  const store = freshStore({ users: { 'admin@test.vn': { role: 'user', hash: T.hashPassword('matkhau1') } }, data: {} });
  T.setMailSender(async () => {
    const e = Error('provider=resend; status=403; key re_secretvalue otp 123456');
    e.safeDetail = e.message;
    throw e;
  });
  try {
    const r = await call({ action: 'adminPasswordlessRequest', email: 'admin@test.vn' });
    assert.equal(r.code, 200);
    const failed = store.state.adminAudit.find(x => x.action === 'email_otp_login_send_failed');
    assert.ok(failed, 'phải ghi audit lỗi gửi mail');
    assert.match(failed.detail, /status=403/);
    assert.doesNotMatch(failed.detail, /re_secretvalue|123456/);
  } finally {
    T.setMailSender(async (_email, otp) => { lastOtp = otp; });
  }
});

test('ADMIN_EMAILS cấp thêm admin: OTP email vào được khu quản trị, admin cũ giữ nguyên', async () => {
  process.env.ADMIN_EMAILS = 'admin2@test.vn, Admin3@test.vn';
  try {
    assert.deepEqual(T.adminEmails(), ['admin@test.vn', 'admin2@test.vn', 'admin3@test.vn']);
    assert.equal(T.accountRole({ users: { 'admin2@test.vn': { role: 'user' } } }, 'admin2@test.vn'), 'admin');
    assert.equal(T.accountRole({ users: {} }, 'admin@test.vn'), 'admin');
    freshStore({ users: {}, data: {} });
    let r = await call({ action: 'emailOtpLoginRequest', email: 'admin2@test.vn' });
    assert.equal(r.code, 200, JSON.stringify(r.json));
    const otp = lastOtp;
    assert.match(otp, /^\d{6}$/);
    r = await call({ action: 'adminOtpVerify', email: 'admin2@test.vn', challengeId: r.json.challengeId, otp });
    assert.equal(r.code, 200, JSON.stringify(r.json));
    const cookie = r.headers['Set-Cookie'].split(';')[0];
    r = await call(undefined, { cookie, method: 'GET' });
    assert.equal(r.json.authed, true);
    assert.equal(r.json.role, 'admin');
    assert.equal(r.json.otpVerified, true);
    r = await call({ action: 'adminOverview' }, { cookie });
    assert.equal(r.code, 200, JSON.stringify(r.json));
  } finally {
    delete process.env.ADMIN_EMAILS;
  }
});

test('OTP email ưu tiên Brevo khi cấu hình, gửi được tới admin ngoài chủ Resend', async () => {
  process.env.BREVO_API_KEY = 'xkeysib-testkey';
  process.env.BREVO_OTP_FROM = 'sender@test.vn';
  const calls = [];
  T.setMailSender(null);
  T.setFetch(async (url, opts) => { calls.push({ url, opts }); return { ok: true, status: 201, json: async () => ({}) }; });
  try {
    assert.equal(T.mailConfigured(), true);
    await T.sendAdminOtpEmail('admin2@test.vn', '123456');
    assert.equal(calls.length, 1);
    assert.match(calls[0].url, /api\.brevo\.com/);
    const body = JSON.parse(calls[0].opts.body);
    assert.equal(body.sender.email, 'sender@test.vn');
    assert.equal(body.to[0].email, 'admin2@test.vn');
    assert.match(body.textContent, /123456/);
  } finally {
    delete process.env.BREVO_API_KEY;
    delete process.env.BREVO_OTP_FROM;
    T.setFetch(null);
    T.setMailSender(async (_email, otp) => { lastOtp = otp; });
  }
});
test('saveSession autoStart: dán link đủ điều kiện tự chạy; thiếu Page/kho báo rõ không chạy', async () => {
  const fb = mkStream({ bankRatio: 50, bank: [{ id: 'b1', text: 'gia nay con giam k cj.', enabled: true, used: false }], pages: [mkPage({ graphId: '111222333', verificationStatus: 'verified', sentCount: 7 })], queue: [{ id: 'old', status: 'sent', text: 'cũ', qc: { score: 90 }, createdAt: Date.now() - 1000, sentAt: Date.now() - 500 }], transcripts: [{ id: 't-old', text: 'cũ' }], logs: [{ id: 'l-old', message: 'cũ' }] });
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  let r = await call({ action: 'saveSession', stream: 'fb', autoStart: true, liveUrl: 'https://www.facebook.com/seoulcenter/videos/1844255770028180' }, { cookie });
  assert.equal(r.json.autoStarted, true); assert.equal(r.json.liveObjectId, '1844255770028180');
  assert.ok(r.json.liveTitle); assert.equal(store.state.data['admin@test.vn'].fb.runState, 'running');
  assert.equal(r.json.clearedFlow.queue, 1); assert.equal(store.state.data['admin@test.vn'].fb.queue.length, 0);
  assert.equal(store.state.data['admin@test.vn'].fb.transcripts.length, 0);
  assert.equal(store.state.data['admin@test.vn'].fb.pages[0].sentCount, 0);
  assert.equal(store.state.data['admin@test.vn'].fb.bankRatio, 50); assert.equal(store.state.data['admin@test.vn'].fb.bank.length, 1);
  const fb2 = mkStream({ bankRatio: 50, pages: [] });
  const store2 = freshStore({ users: {}, data: { 'admin@test.vn': { fb: fb2, tiktok: T.streamDef('tiktok') } } });
  const cookie2 = await login();
  r = await call({ action: 'saveSession', stream: 'fb', autoStart: true, liveUrl: 'https://www.facebook.com/watch/?v=123456789' }, { cookie: cookie2 });
  assert.equal(r.json.autoStarted, false); assert.equal(r.json.missing.length, 2);
  assert.equal(store2.state.data['admin@test.vn'].fb.runState, 'stopped');
});
test('saveSession link mới thay mã/tên cũ và ghi thời gian lưu', async () => {
  const fb = mkStream({ bankRatio: 0, liveUrl: 'https://www.facebook.com/share/v/1Nfk7aaBrY/', liveTitle: 'Seoul Center', liveObjectId: '1844255770028180', pages: [mkPage({ graphId: '111222333', verificationStatus: 'verified' })] });
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  const r = await call({ action: 'saveSession', stream: 'fb', autoStart: true, liveUrl: 'https://www.facebook.com/thammyvienseoulcenter/videos/1350941010496540', liveTitle: 'Seoul Center', liveObjectId: '1844255770028180' }, { cookie });
  assert.equal(r.json.liveObjectId, '1350941010496540');
  assert.equal(r.json.autoStarted, true); assert.ok(r.json.liveSavedAt > 0);
  assert.equal(store.state.data['admin@test.vn'].fb.liveObjectId, '1350941010496540');
});
test('savedAt: mọi mục lưu đều ghi thời gian + persona mặc định lưu thật', async () => {
  const fb = mkStream({ bankRatio: 0, pages: [mkPage({ graphId: '111222333', verificationStatus: 'verified' })] });
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  const actions = [
    { action: 'saveBankSettings', stream: 'fb', text: 'gia nay con giam k cj.', bankRatio: 25, mode: 'dry_run', spacingMin: 45, spacingMax: 61, hourlyLimit: 30 },
    { action: 'saveAutoSettings', stream: 'fb', autoChunkSec: 20, autoSttEngine: 'phowhisper', autoCommentsPerChunk: 2, commentsPerTranscript: 2, lowercaseStart: true, autoApprove: true, defaultPersonaKnowledge: 'medium', defaultPersonaSpelling: 'correct' },
    { action: 'saveAiSettings', stream: 'fb', geminiModel: 'gemini-3.5-flash-lite' },
    { action: 'saveRule', stream: 'fb', fromText: 'giá', toText: 'gia' },
    { action: 'togglePage', stream: 'fb', id: fb.pages[0].id },
  ];
  for (const a of actions) {
    const r = await call(a, { cookie });
    assert.equal(r.code, 200, a.action + ' ' + JSON.stringify(r.json));
  }
  const st = store.state.data['admin@test.vn'].fb;
  for (const k of ['bank', 'settings', 'worker', 'ai', 'rules', 'pages'])
    assert.ok(st.savedAt[k] > 0, 'savedAt.' + k);
  assert.equal(st.defaultPersonaKnowledge, 'medium');
  assert.equal(st.defaultPersonaSpelling, 'correct');
  assert.ok(st.pages[0].updatedAt > 0);
  assert.ok(st.rules.at(-1).updatedAt > 0);
});
test('resetSession: xóa comment chờ/transcript/log cũ, giữ Page/kho/phiên live, chạy lại; transcript cũ bị chặn', async () => {
  const page = mkPage({ graphId: '111222333', verificationStatus: 'verified', sentCount: 9, lastUsedAt: 123 });
  const fb = mkStream({ bankRatio: 50, runState: 'paused', hostCount: 4, bankCount: 3, lastPageIdx: 0,
    liveUrl: 'https://www.facebook.com/thammyvienseoulcenter/videos/1350941010496540',
    liveObjectId: '1350941010496540', liveTitle: 'Seoul Center', pages: [page],
    bank: [{ id: 'b1', text: 'gia nay con giam k cj.', enabled: true, used: false }],
    queue: [
      { id: 'q1', status: 'pending', text: 'comment chờ cũ', pageId: page.id, createdAt: Date.now() - 1000, scheduledAt: Date.now() + 60000 },
      { id: 'q2', status: 'sent', text: 'comment đã đăng', pageId: page.id, createdAt: Date.now() - 1000, sentAt: Date.now() - 500 },
    ],
    transcripts: [{ id: 't1', text: 'transcript cũ', at: 1, source: 'auto-stt' }],
    logs: [{ id: 'l1', at: 1, level: 'info', message: 'log cũ' }],
    recentChunkIds: ['chunk-cu'] });
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  const r = await call({ action: 'resetSession', stream: 'fb' }, { cookie });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.ok(r.json.resetAt > 0);
  assert.equal(r.json.clearedPending, 1);
  assert.equal(r.json.clearedTranscripts, 1);
  assert.equal(r.json.clearedLogs, 1);
  const st = store.state.data['admin@test.vn'].fb;
  assert.equal(st.runState, 'running');
  assert.equal(st.resetAt, r.json.resetAt);
  assert.deepEqual(st.queue, []); // luồng cũ trong tool bị xóa toàn bộ, comment công khai không bị xóa
  assert.equal(st.transcripts.length, 0);
  assert.equal(st.logs.length, 1);
  assert.match(st.logs[0].message, /Đã đặt lại lúc/);
  assert.equal(st.pages.length, 1);
  assert.equal(st.bank.length, 1);
  assert.equal(st.liveObjectId, '1350941010496540');
  assert.equal(st.pages[0].sentCount, 0); assert.equal(st.hostCount, 0); assert.equal(st.bankCount, 0);
  // Transcript sinh trước mốc đặt lại bị chặn; transcript mới qua được.
  const stale = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', text: 'host nói đoạn cũ trước reset', resetAt: 0 }, { cookie });
  assert.equal(stale.json.skipped, true);
  assert.equal(stale.json.reason, 'stale-reset');
  assert.equal(store.state.data['admin@test.vn'].fb.transcripts.length, 0);
  const fresh = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', text: 'host nói đoạn mới nhất sau reset', resetAt: r.json.resetAt }, { cookie });
  assert.equal(fresh.json.skipped, undefined);
  assert.equal(store.state.data['admin@test.vn'].fb.transcripts.length, 1);
  // Chưa set phiên live thì báo rõ, không reset nửa vời.
  const store2 = freshStore({ users: {}, data: { 'admin@test.vn': { fb: mkStream({}), tiktok: T.streamDef('tiktok') } } });
  const cookie2 = await login();
  const bad = await call({ action: 'resetSession', stream: 'fb' }, { cookie: cookie2 });
  assert.equal(bad.code, 400);
  assert.match(bad.json.error, /Chưa set phiên live/);
});
test('25/12 xưng hô: khóa cặp cố định từng Page, chặn lộn vai hỏi/trả lời', () => {
  const chi35 = mkPage({ personaVoice: 'chi-35' }); // xưng chị, gọi host em
  const good = T.validateAiComments({ comments: ['mày chị thưa vs trổ đỏ, combo này em sửa đc k.'] },
    { text: 'Phun xăm mày combo sửa mày trổ đỏ.', count: 1, page: chi35 });
  assert.equal(good.ok, true, JSON.stringify(good));
  assert.match(good.comments[0], /mày chị/); // normalize không đảo thành mày em
  for (const badText of [
    'em ơi chị báo giá combo giúp em nha.', // tự trả lời như host
    'mày em thưa, chị sửa combo này đc k anh.', // đại từ ngoài cặp
    'chị yên tâm, bên chị cam kết combo này đẹp nha em.', // giọng shop
    'combo này em inbox cho chị nha.', // CTA như host
  ]) {
    const bad = T.validateAiComments({ comments: [badText] },
      { text: 'Phun xăm mày combo ưu đãi hôm nay.', count: 1, page: chi35 });
    assert.equal(bad.ok, false, badText);
    assert.match(bad.error, /lộn|cam kết/, badText);
  }
  const prompt = T.buildGeminiPrompt({ text: 'Combo phun xăm mày ưu đãi.', count: 1, page: chi35 });
  assert.match(prompt, /KHÓA VAI XƯNG HÔ/);
  assert.match(prompt, /xưng “chị”, gọi host “em”/);
});
test('25/12 hàng đợi: tối đa 5 chờ, giãn 120s không hủy trước giờ hẹn, quá 5 phút tự hủy', async () => {
  assert.equal(T.MAX_PENDING, 5);
  const nowMs = Date.now();
  const st = mkStream({ queue: Array.from({ length: 7 }, (_, i) => mkItem({
    id: 'q' + i, createdAt: nowMs - i * 1000, scheduledAt: nowMs + 60000 })) });
  T.pruneStream(st, nowMs);
  assert.equal(st.queue.filter(q => q.status === 'pending').length, 5);
  const old = mkStream({ queue: [mkItem({ createdAt: nowMs - 4 * 60e3, scheduledAt: nowMs })] });
  T.pruneStream(old, nowMs);
  assert.equal(old.queue[0].status, 'pending'); // hẹn +4 phút, chưa tới hạn chờ 5 phút
  old.queue[0].createdAt = nowMs - 6 * 60e3;
  T.pruneStream(old, nowMs);
  assert.equal(old.queue[0].status, 'cancelled');
  assert.match(old.queue[0].error, /quá 5 phút.*không mất lượt Page/);
  const full = mkStream({ runState: 'running', bankRatio: 0,
    pages: [mkPage({ token: 'x' })],
    queue: Array.from({ length: 5 }, (_, i) => mkItem({
      id: 'f' + i, createdAt: nowMs, scheduledAt: nowMs + 60000 })) });
  const made = await T.genQueue(full, 'Phun xăm mày combo hôm nay ưu đãi, bao lâu bong vậy.', 'host');
  assert.equal(made.length, 0);
  assert.equal(full.queue.filter(q => q.status === 'pending').length, 5);
});
test('25/12 tạm dừng: vẫn lưu CC mới nhất, không sinh/gửi; chạy lại hủy pending cũ', async () => {
  const store = freshStore(); const cookie = await login();
  await call({ action: 'setRun', stream: 'fb', state: 'paused' }, { cookie });
  let r = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', text: 'host đang nói ưu đãi triệt lông hôm nay còn bao lâu' });
  assert.equal(r.json.paused, true); assert.equal(r.json.transcriptSaved, true); assert.equal(r.json.made.length, 0);
  let st = store.state.data['admin@test.vn'].fb;
  assert.match(st.transcripts[0].text, /triệt lông/);
  assert.equal(st.queue.filter(q => q.status === 'pending').length, 0);
  st.queue.push(mkItem({ id: 'old-pending', createdAt: Date.now() - 60000, scheduledAt: Date.now() + 60000 }));
  r = await call({ action: 'setRun', stream: 'fb', state: 'running' }, { cookie });
  st = store.state.data['admin@test.vn'].fb;
  assert.equal(st.queue.length, 0); // chạy lại mặc định xóa luồng cũ
  assert.ok(st.resetAt > 0);
});
test('luật cứng thay QC điểm: chỉ chặn 8 trắng/lặp ý/trần giá, không chấm điểm', async () => {
  const page = mkPage({ id: 'qc-page', graphId: '1489669244239999', personaVoice: 'sinh-vien' });
  const good = T.qcComment('e sợ đau nên phun xăm mày có bị sưng hay kiêng gì k cj.', {
    transcript: 'Phun xăm mày combo hôm nay', page, recentComments: [] });
  assert.equal(good.pass, true, JSON.stringify(good));
  // Pending chứa 8 trắng bị chặn ngay trước dispatch, không gọi Graph.
  const st = mkStream({ mode: 'eaa_live', liveObjectId: '123456789', pages: [page] });
  const item = mkItem({ pageId: page.id, pageName: 'Trịnh Tú Uyên', text: 'e sợ làm 8 trắng xong da mỏng đi cj.', transcript: 'deal 8 trắng hôm nay' });
  delete item.qc;
  st.queue = [item];
  let called = 0; T.setFetch(async () => { called++; return { ok: true, json: async () => ({ id: 'x' }) }; });
  const r = await T.dispatch(st, item, { save: async () => {} });
  T.setFetch(null);
  assert.equal(r.cancelled, true); assert.equal(called, 0);
  assert.equal(item.status, 'cancelled'); assert.equal(item.qc.pass, false);
});
test('genQueue đưa comment qua luật cứng vào pending kèm ý định', async () => {
  const st = mkStream({ bankRatio: 0, spacingMin: 120, spacingMax: 120, pages: [mkPage()] });
  const made = await T.genQueue(st, 'Phun xăm mày combo hôm nay ưu đãi, làm xong bao lâu bong và kiêng gì vậy', 'host', { count: 1 });
  assert.equal(made.length, 1);
  assert.equal(made[0].qc.pass, true);
  assert.ok(made[0].qc.intent);
});

test('thuật ngữ STT: comment chứa 8 trắng bị QC chặn bỏ, không tự đoán sửa', () => {
  const page = mkPage();
  const c1 = T.normalize('e sinh viên sợ làm dịch vụ 8 trắng này xong da bị mỏng yếu đi cj', null, page);
  assert.match(c1, /8 trắng/, 'normalize không tự đoán sửa thành tắm trắng');
  const bad = T.qcComment(c1, {
    transcript: 'host nói dịch vụ 8 trắng nhau thai cừu ưu đãi', page, recentComments: [] });
  assert.equal(bad.pass, false); assert.match(bad.reasons.join(';'), /STT nghe sai|8 trắng/);
  const v = T.validateAiComments({ comments: ['e sợ làm 8 trắng xong da mỏng đi cj.'] },
    { text: 'host nói 8 trắng nhau thai cừu', count: 1, page });
  assert.equal(v.ok, false); assert.match(v.error, /STT nghe sai|bỏ comment/);
  // ủ trắng là thuật ngữ thật khi host nói ủ trắng: không chặn
  assert.equal(T.strangeServiceTermError('ủ trắng body có kiêng nắng k cj.', 'host nói ủ trắng body'), '');
  assert.ok(T.strangeServiceTermError('làm ủ trắng có rát k cj.', 'host nói tắm trắng nhau thai'));
});

test('đa dạng ý định: hỏi giá tối đa 1/5, không lặp ý liên tiếp', () => {
  assert.equal(T.commentAspect('b ơi giá này còn giảm nữa k ạ'), 'price');
  assert.notEqual(T.commentAspect('sau tắm trắng có kiêng nắng nhiu kh em'), 'price');
  assert.notEqual(T.commentAspect('e sinh viên sợ tắm trắng xong da mỏng đi cj'), 'price');
  const recent = ['chị ơi giá này còn giảm nữa không ạ'];
  assert.match(T.intentGateError('ưu đãi hôm nay còn bao nhiêu vậy chị', recent), /hỏi giá|liên tiếp/);
  assert.equal(T.intentGateError('sau tắm trắng kiêng nắng bao lâu vậy chị', recent), '');
  assert.match(T.intentGateError('kiêng makeup mấy ngày vậy chị', ['sau làm kiêng gì vậy chị']), /liên tiếp/);
  const page = mkPage();
  const qc = T.qcComment('b ơi giá này còn giảm nữa k ạ.', {
    transcript: 'ưu đãi tắm trắng hôm nay', page,
    recentComments: ['da e khô làm tắm trắng có rát k cj.', 'giá tắm trắng hôm nay sao vậy chị.'] });
  assert.equal(qc.pass, false);
});

test('học cấu trúc kho: profile ý định/mở đầu và mẫu xoay vòng không lặp', () => {
  const bank = [
    'giá tắm trắng hôm nay bao nhiêu vậy chị', 'sau tắm trắng kiêng nắng mấy ngày chị',
    'e ở tỉnh xa chi nhánh nào gần vậy cj', 'mk mới làm tắm trắng hôm qua da mềm ghê b',
    'đặt lịch cuối tuần còn suất không chị', 'quy trình tắm trắng gồm mấy bước vậy chị',
    'làm tắm trắng mấy buổi thì thấy sáng da chị', 'bạn e làm rồi khen da đều màu nè cj',
  ].map((text, i) => ({ id: 'b' + i, text, enabled: true, used: false, updatedAt: i }));
  const pr = T.bankStructureProfile(bank);
  assert.equal(pr.total, 8); assert.ok(pr.byIntent.price >= 1);
  assert.ok(pr.avgWords > 3); assert.ok(Array.isArray(pr.topOpenings));
  const { examples } = T.pickBankStructureExamples(bank, ['giá này còn giảm nữa không chị'], 6);
  assert.ok(examples.length >= 4);
  assert.ok(!examples.some(ex => ex.intent === 'price'), 'giá đầy trần thì mẫu không đưa ý giá');
  const openings = examples.map(ex => ex.opening);
  assert.equal(new Set(openings).size, openings.length, 'mẫu không lặp mở đầu');
  const prompt = T.buildGeminiPrompt({ text: 'host nói tắm trắng nhau thai cừu', count: 1,
    recentComments: ['giá này còn giảm nữa không chị'], pages: [mkPage()], page: mkPage(), bank });
  assert.match(prompt, /Mẫu cấu trúc học từ kho/);
  assert.match(prompt, /hỏi giá\/ưu đãi tối đa 1 trong 5/);
  assert.match(prompt, /8 trắng/);
});

test('resolveFbUrl + verifyFbLiveObject: thử ứng viên redirect/HTML và kiểm chứng Graph fields=id', async () => {
  const fb = mkStream({ bankRatio: 0, mode: 'eaa_live', pages: [mkPage({ graphId: '111222333', verificationStatus: 'verified' })] });
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  T.setFetch(async (url) => {
    const s = String(url);
    if (s.includes('facebook.com/share/v/1EjqQPoYK4')) {
      return { ok: true, status: 302, headers: { get: k => k.toLowerCase() === 'location' ? 'https://www.facebook.com/thammyvienseoulcenter/videos/1816722812950998/' : '' } };
    }
    if (s.includes('facebook.com/thammyvienseoulcenter/videos/1816722812950998')) {
      return { ok: true, status: 200, url: s, headers: { get: () => '' }, text: async () => '<html><meta property="og:url" content="https://www.facebook.com/thammyvienseoulcenter/videos/1816722812950998/"><script>{"post_id":"1922022405637912"}</script></html>' };
    }
    if (s.includes('graph.facebook.com/v21.0/1816722812950998?fields=id')) {
      return { ok: false, status: 400, json: async () => ({ error: { code: 100, error_subcode: 33, message: "Unsupported post request. Object with ID '1816722812950998' does not exist" } }) };
    }
    if (s.includes('graph.facebook.com/v21.0/1922022405637912?fields=id')) {
      return { ok: true, status: 200, json: async () => ({ id: '1922022405637912' }) };
    }
    throw Error('unexpected fetch: ' + s);
  });
  try {
    const r = await call({ action: 'saveSession', stream: 'fb', autoStart: true, liveUrl: 'https://www.facebook.com/share/v/1EjqQPoYK4/' }, { cookie });
    assert.equal(r.code, 200);
    assert.equal(r.json.autoStarted, true);
    assert.equal(r.json.liveObjectId, '1922022405637912');
    assert.equal(r.json.fb.liveObjectVerifyStatus, 'verified');
    assert.equal(r.json.fb.liveObjectVerifyTrace.length, 2);
    assert.equal(r.json.fb.liveObjectVerifyTrace[0].ok, false);
    assert.equal(r.json.fb.liveObjectVerifyTrace[1].ok, true);
    assert.match(r.json.fb.liveObjectVerifyReason, /1922022405637912/);
  } finally { T.setFetch(null); }
});

test('saveSession: chặn autoStart khi Graph GET fields=id thất bại cho mọi ứng viên', async () => {
  const fb = mkStream({ bankRatio: 0, mode: 'eaa_live', pages: [mkPage({ graphId: '111222333', verificationStatus: 'verified' })] });
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  T.setFetch(async (url) => {
    const s = String(url);
    if (s.includes('graph.facebook.com/')) {
      return { ok: false, status: 400, json: async () => ({ error: { code: 100, error_subcode: 33, message: "Unsupported post request. Object with ID '1816722812950998' does not exist" } }) };
    }
    return { ok: true, status: 200, url: s, headers: { get: () => '' }, text: async () => '<html></html>' };
  });
  try {
    const r = await call({ action: 'saveSession', stream: 'fb', autoStart: true, liveUrl: 'https://www.facebook.com/thammyvienseoulcenter/videos/1816722812950998/' }, { cookie });
    assert.equal(r.code, 200);
    assert.equal(r.json.autoStarted, false);
    assert.equal(store.state.data['admin@test.vn'].fb.runState, 'stopped');
    assert.equal(r.json.fb.liveObjectVerifyStatus, 'failed');
    assert.ok(r.json.missing.some(m => m.includes('không load/comment được')));
  } finally { T.setFetch(null); }
});

test('verify Graph #10 đọc object: không chặn autoStart, dispatch #10 thì dừng báo đỏ', async () => {
  const page = mkPage({ graphId: '111222333', verificationStatus: 'verified' });
  const fb = mkStream({ bankRatio: 0, mode: 'eaa_live', pages: [page] });
  freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  T.setFetch(async (url) => {
    const s = String(url);
    if (s.includes('graph.facebook.com/')) {
      return { ok: false, status: 403, json: async () => ({ error: { code: 10, message: '(#10) Application does not have permission for this action' } }) };
    }
    return { ok: true, status: 200, url: s, headers: { get: () => '' }, text: async () => '<html></html>' };
  });
  try {
    const r = await call({ action: 'saveSession', stream: 'fb', autoStart: true, liveUrl: 'https://www.facebook.com/thammyvienseoulcenter/videos/1061410783693487/' }, { cookie });
    assert.equal(r.code, 200);
    assert.equal(r.json.autoStarted, true);
    assert.equal(r.json.liveObjectId, '1061410783693487');
    assert.equal(r.json.fb.liveObjectVerifyStatus, 'unverified');
    assert.match(r.json.fb.liveObjectVerifyReason, /Graph #10/);
    // Dispatch thật mà Graph cũng trả #10: dừng ngay, không retry đốt attempts
    const st = r.json.fb;
    const item = mkItem({ pageId: page.id, pageName: page.name, qc: { pass: true, reasons: [] } });
    const stream = mkStream({ mode: 'eaa_live', runState: 'running', liveObjectId: '1061410783693487', pages: [page], queue: [item] });
    const res = await T.dispatch(stream, stream.queue[0]);
    assert.equal(res.stopped, true);
    assert.equal(res.configError, true);
    assert.equal(stream.runState, 'stopped');
    assert.equal(stream.lastDispatchError.code, 10);
    assert.equal(stream.liveObjectVerifyStatus, 'failed');
  } finally { T.setFetch(null); }
});

test('dispatch: lỗi Graph 100/33 dừng dispatch, không retry đốt attempts, ghi lastDispatchError và chặn setRun', async () => {
  const page = mkPage({ graphId: '111222333', verificationStatus: 'verified' });
  const item = mkItem({ pageId: page.id, pageName: page.name });
  const fb = mkStream({ mode: 'eaa_live', runState: 'running', liveUrl: 'https://www.facebook.com/videos/1816722812950998', liveObjectId: '1816722812950998', pages: [page], queue: [item] });
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  T.setFetch(async () => ({
    ok: false, status: 400,
    json: async () => ({ error: { code: 100, error_subcode: 33, message: "Unsupported post request. Object with ID '1816722812950998' does not exist" } }),
  }));
  try {
    const res = await T.dispatch(store.state.data['admin@test.vn'].fb, store.state.data['admin@test.vn'].fb.queue[0]);
    assert.equal(res.stopped, true);
    assert.equal(res.configError, true);
    const st = store.state.data['admin@test.vn'].fb;
    assert.equal(st.runState, 'stopped');
    assert.equal(st.queue[0].status, 'failed');
    assert.equal(st.queue[0].attempts, 1);
    assert.equal(st.lastDispatchError.code, 100);
    assert.equal(st.lastDispatchError.subcode, 33);
    assert.equal(st.lastDispatchError.configError, true);
    assert.equal(st.liveObjectVerifyStatus, 'failed');
    const blocked = await call({ action: 'setRun', stream: 'fb', state: 'running' }, { cookie });
    assert.equal(blocked.code, 400);
    assert.match(blocked.json.error, /không comment được/);
  } finally { T.setFetch(null); }
});

test('pubStream health: báo workerAlive, tuổi heartbeat, cảnh báo >180s, transcript cuối và lastDispatchError', () => {
  const tNow = Date.now();
  const st = mkStream({
    runState: 'running',
    workerLastSeenAt: tNow - 200e3,
    transcripts: [{ id: 't1', text: 'host nói', at: tNow - 30e3, source: 'auto-stt' }],
    lastDispatchError: { at: tNow - 10e3, code: 100, subcode: 33, message: 'Unsupported post request', configError: true },
    liveObjectVerifyStatus: 'failed',
    liveObjectVerifyError: 'Graph 100/33',
  });
  const pub = T.pubStream(st);
  assert.equal(pub.health.workerAlive, false);
  assert.ok(pub.health.workerHeartbeatAgeSec >= 199);
  assert.equal(pub.health.workerStale180, true);
  assert.equal(pub.health.lastTranscriptAt, st.transcripts[0].at);
  assert.equal(pub.health.lastDispatchError.code, 100);
  assert.equal(pub.health.liveObjectVerifyStatus, 'failed');
});

test('UI index.html: syntax script hợp lệ, có chống double-click/trùng lệnh và dashboard health', async () => {
  const fs = await import('node:fs');
  const vm = await import('node:vm');
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  const m = html.match(/<script>([\s\S]*)<\/script>/);
  assert.ok(m, 'index.html phải có thẻ <script>');
  new vm.Script(m[1]); // kiểm tra syntax JS không lỗi
  assert.match(html, /id="dashAlert"/);
  assert.match(html, /inFlightActions/);
  assert.match(html, /saveSessionBusy/);
  assert.match(html, /loadBusy/);
  assert.doesNotMatch(html, /addEventListener\('popstate',applyHash\)/);
});

test('dispatch nhiều Page: Page đầu Graph #10 thì thử Page sau, không dừng phiên, không đốt attempts', async () => {
  const p1 = mkPage({ id: 'pa', name: 'Page A', token: T.encryptToken('tokenA') });
  const p2 = mkPage({ id: 'pb', name: 'Page B', token: T.encryptToken('tokenB') });
  const item = mkItem({ pageId: 'pa', pageName: 'Page A' });
  const st = mkStream({ mode: 'eaa_live', runState: 'running', liveObjectId: '1061410783693487', pages: [p1, p2], queue: [item] });
  let calls = 0;
  T.setFetch(async (url, opts) => {
    calls++;
    const body = String(opts?.body || '');
    if (body.includes('tokenA')) return { ok: false, status: 403, json: async () => ({ error: { code: 10, message: '(#10) Application does not have permission for this action' } }) };
    return { ok: true, status: 200, json: async () => ({ id: 'cmt_123' }) };
  });
  try {
    const r1 = await T.dispatch(st, st.queue[0]);
    assert.equal(r1.reassigned, true);
    assert.equal(st.runState, 'running');
    assert.equal(st.queue[0].status, 'pending');
    assert.equal(st.queue[0].pageId, null, 'pending không khóa Page'); assert.equal(st.queue[0].suggestedPageId, 'pb');
    assert.equal(st.queue[0].attempts, 0, 'lỗi cấu hình không đốt attempts');
    assert.equal(st.lastDispatchError.kind, 'permission');
    assert.equal(st.lastDispatchError.pageName, 'Page A');
    assert.deepEqual(st.lastDispatchError.triedPages, ['Page A']);
    assert.equal(st.lastDispatchError.exhausted, false);
    st.queue[0].retryAt = 0;
    const r2 = await T.dispatch(st, st.queue[0], { force: true });
    assert.equal(r2.ok, true);
    assert.equal(st.queue[0].status, 'sent');
    assert.equal(calls, 2);
  } finally { T.setFetch(null); }
});

test('dispatch nhiều Page: mọi Page đều Graph #10 mới dừng + báo đỏ, ghi đủ Page đã thử', async () => {
  const p1 = mkPage({ id: 'pa', name: 'Page A', token: T.encryptToken('tokenA') });
  const p2 = mkPage({ id: 'pb', name: 'Page B', token: T.encryptToken('tokenB') });
  const item = mkItem({ pageId: 'pa', pageName: 'Page A' });
  const st = mkStream({ mode: 'eaa_live', runState: 'running', liveObjectId: '1061410783693487', pages: [p1, p2], queue: [item] });
  T.setFetch(async () => ({ ok: false, status: 403, json: async () => ({ error: { code: 10, message: '(#10) Application does not have permission for this action' } }) }));
  try {
    const r1 = await T.dispatch(st, st.queue[0]);
    assert.equal(r1.reassigned, true);
    st.queue[0].retryAt = 0;
    const r2 = await T.dispatch(st, st.queue[0], { force: true });
    assert.equal(r2.stopped, true);
    assert.equal(st.runState, 'stopped');
    assert.equal(st.queue[0].status, 'failed');
    assert.deepEqual(st.lastDispatchError.triedPages, ['Page A', 'Page B']);
    assert.equal(st.lastDispatchError.exhausted, true);
  } finally { T.setFetch(null); }
});

test('classifyGraphError + verify lỗi hỗn hợp không chặn oan, chỉ 100/33 mọi lượt mới failed', async () => {
  assert.equal(T.classifyGraphError(10, null, ''), 'permission');
  assert.equal(T.classifyGraphError(100, 33, ''), 'object_not_found');
  assert.equal(T.classifyGraphError(190, null, ''), 'token_invalid');
  assert.equal(T.classifyGraphError(613, null, ''), 'rate_limit');
  const p1 = mkPage({ id: 'pa', name: 'Page A', token: T.encryptToken('tokenA') });
  const p2 = mkPage({ id: 'pb', name: 'Page B', token: T.encryptToken('tokenB') });
  const st = mkStream({ mode: 'eaa_live', pages: [p1, p2] });
  const v = await T.verifyFbLiveObject(st, [{ id: '1061410783693487', source: 'url' }], {
    fetchImpl: async (url) => String(url).includes('tokenA')
      ? { ok: false, status: 403, json: async () => ({ error: { code: 10, message: '(#10) no permission' } }) }
      : { ok: false, status: 400, json: async () => ({ error: { code: 190, message: 'token expired' } }) },
  });
  assert.equal(v.status, 'unverified');
  assert.equal(v.verifiedId, '1061410783693487');
  assert.ok(v.trace.every(t => t.kind && t.pageName));
});

test('UI dashboard gọn + Thông báo: lỗi/log/verify gom vào mục riêng, dashboard chỉ badge', async () => {
  const fs = await import('node:fs');
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  assert.doesNotMatch(html, /()=>\{const f=st\.queue/);
  assert.match(html, /id="screen-notifications"/);
  assert.match(html, /id="navNotif"/);
  assert.match(html, /id="notifBadge"/);
  assert.match(html, /id="dashNotifBadge"/);
  assert.match(html, /function allNotifications\(\)/);
  assert.match(html, /function streamNotifications\(key\)/);
  assert.match(html, /Lỗi gửi comment/);
  assert.match(html, /Đã thử Page/);
  assert.match(html, /Worker mất heartbeat/);
  assert.match(html, /Transcript chậm/);
  assert.match(html, /Bản cập nhật · Nút Chạy\/Tắt tool/);
  assert.match(html, /markNotificationsRead/);
  // Chữ thừa đã gỡ khỏi dashboard chính
  assert.doesNotMatch(html, /id="dashMode"/);
  assert.doesNotMatch(html, /Mặc định auto xuyên suốt/);
  assert.doesNotMatch(html, /Log mới nhất:/);
  assert.doesNotMatch(html, /Điều phối cùng live:/);
  assert.doesNotMatch(html, /comment chờ lâu nhất/);
});

test('serviceFocus: prompt luôn ghim dịch vụ setup sẵn, host nói giá vẫn chuyển góc không hỏi giá', () => {
  const focus = { enabled: true, name: 'phun xăm mày', benefits: 'tự nhiên, không cần kẻ mày', audience: 'mày thưa, sợ đậm', sampleQuestions: 'làm có đau không chị\ngiá bao nhiêu chị' };
  const prompt = T.buildGeminiPrompt({ text: 'giá hôm nay giảm sâu, chốt nhanh nha', count: 2, page: mkPage(), serviceFocus: focus });
  assert.match(prompt, /DANH SÁCH DỊCH VỤ GHIM[\s\S]*phun xăm mày/);
  assert.match(prompt, /chuyển góc sang trải nghiệm, quy trình, đau\/sưng, kết quả/);
  assert.match(prompt, /hỏi giá vẫn tối đa 1\/5/);
  const st = mkStream({ serviceFocus: focus });
  const cands = T.serviceFocusComments(st, mkPage());
  assert.ok(cands.length >= 8);
  assert.ok(cands.every(c => T.commentAspect(c) !== 'price'), 'mẫu/fallback dịch vụ không hỏi giá');
  assert.ok(cands.some(c => c.includes('phun xăm mày')));
});

test('serviceFocus: lưu bền qua action và hiện trong pubStream/UI', async () => {
  freshStore();
  const cookie = await login();
  let r = await call({ action: 'saveServiceFocus', stream: 'fb', serviceFocus: { enabled: true, name: 'tắm trắng', benefits: 'da sáng đều màu', audience: 'da xỉn màu', sampleQuestions: 'sau làm kiêng nắng mấy ngày chị' } }, { cookie });
  assert.equal(r.code, 200);
  assert.equal(r.json.fb.serviceFocus.name, 'tắm trắng');
  assert.ok(r.json.fb.savedAt.service > 0);
  r = await call({ action: 'saveSession', stream: 'fb', liveUrl: 'https://www.facebook.com/seoulcenter/videos/1061410783693487' }, { cookie });
  assert.equal(r.json.fb.serviceFocus.name, 'tắm trắng', 'đổi link live vẫn giữ dịch vụ ghim');
  const fs = await import('node:fs');
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  assert.match(html, /Dịch vụ ghim của phiên live/);
  assert.match(html, /saveServiceFocus/);
});

test('Prompt Gemini: hiện mặc định, lưu bền, khôi phục mặc định và nạp vào prompt sinh comment', async () => {
  freshStore();
  const cookie = await login();
  let r = await call({ action: 'saveGeminiPrompt', stream: 'fb', geminiPrompt: 'Ưu tiên hỏi cảm giác sau làm, không hỏi giá.' }, { cookie });
  assert.equal(r.code, 200);
  assert.match(r.json.fb.geminiPrompt, /Ưu tiên hỏi cảm giác sau làm, không hỏi giá\.[\s\S]*dấu chấm cuối câu/);
  assert.match(r.json.fb.geminiPromptDefault, /khách thật/);
  const prompt = T.buildGeminiPrompt({ text: 'host đang nói giá', count: 1, page: mkPage(), serviceFocus: { enabled: true, name: 'phun xăm mày' }, customPrompt: r.json.fb.geminiPrompt });
  assert.match(prompt, /PROMPT GEMINI TÙY CHỈNH/);
  assert.match(prompt, /Ưu tiên hỏi cảm giác sau làm/);
  assert.match(prompt, /DANH SÁCH DỊCH VỤ GHIM[\s\S]*phun xăm mày/);
  r = await call({ action: 'saveGeminiPrompt', stream: 'fb', geminiPrompt: '' }, { cookie });
  assert.equal(r.json.fb.geminiPrompt, T.DEFAULT_GEMINI_PROMPT);
  const fs = await import('node:fs');
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  assert.match(html, /3\.0<\/span> Prompt Gemini/);
  assert.match(html, /id="geminiPrompt"/);
  assert.match(html, /Khôi phục mặc định/);
  assert.match(html, /saveGeminiPrompt/);
});

test('nhiều dịch vụ ghim: lưu danh sách, dịch vụ chính, tỉ lệ, bật/tắt, host nhắc ưu tiên và xoay vòng', async () => {
  freshStore();
  const cookie = await login();
  const list = [
    { id:'a', name:'phun xăm mày', isPrimary:true, weight:60, enabled:true, benefits:'tự nhiên', audience:'mày thưa', sampleQuestions:'làm có sưng không chị' },
    { id:'b', name:'tắm trắng', weight:40, enabled:true, benefits:'da sáng đều màu', audience:'da xỉn màu', sampleQuestions:'sau làm kiêng nắng mấy ngày chị' },
    { id:'c', name:'dịch vụ đã tắt xyz', weight:20, enabled:false },
  ];
  let r = await call({ action:'saveServiceFocus', stream:'fb', serviceFocusList:list }, { cookie });
  assert.equal(r.code, 200);
  assert.equal(r.json.fb.serviceFocusList.length, 3);
  assert.equal(r.json.fb.serviceFocus.name, 'phun xăm mày');
  const st = mkStream({ serviceFocusList:list });
  assert.equal(T.activeServiceFocusList(st).length, 2);
  assert.equal(T.pickServiceFocus(st, 'giờ host nói tắm trắng nè', []).name, 'tắm trắng');
  assert.equal(T.pickServiceFocus(st, 'giá giảm sâu nha', ['phun xăm mày có đau không chị','phun xăm mày mấy buổi chị']).name, 'tắm trắng', 'xoay vòng tránh dồn dịch vụ chính');
  const prompt = T.buildGeminiPrompt({ text:'giá giảm sâu', count:2, page:mkPage(), serviceFocusList:list, selectedServiceFocus:T.pickServiceFocus(st,'giá giảm sâu',[]), customPrompt:'Ưu tiên hỏi cảm giác thật.' });
  assert.match(prompt, /DANH SÁCH DỊCH VỤ GHIM/);
  assert.match(prompt, /phun xăm mày \[dịch vụ chính\] · tỉ lệ xoay vòng 60%/);
  assert.match(prompt, /tắm trắng · tỉ lệ xoay vòng 40%/);
  assert.doesNotMatch(prompt, /dịch vụ đã tắt xyz/);
  assert.match(prompt, /Host nhắc rõ dịch vụ nào thì ưu tiên dịch vụ đó/);
  assert.match(prompt, /PROMPT GEMINI TÙY CHỈNH/);
  const fs = await import('node:fs');
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  assert.match(html, /Thêm dịch vụ/);
  assert.match(html, /Lưu danh sách dịch vụ/);
  assert.match(html, /svc-primary/);
  assert.match(html, /Prompt Gemini/);
});

/* ----- chống lặp Page/ý 29/12/2026 (Hương Lan 2 comment liên tiếp) ----- */
test('chống lặp: genQueue giãn Page, không Page nào 2 comment liên tiếp khi còn Page khác', async () => {
  const pages = [
    mkPage({ id: 'huong-lan', name: 'Hương Lan', graphId: '111111', lastAssignedAt: Date.now(), lastUsedAt: Date.now() }),
    mkPage({ id: 'lan-nguyen', name: 'Lan Nguyen Tran', graphId: '222222' }),
    mkPage({ id: 'trinh-tu-uyen', name: 'Trịnh Tú Uyên', graphId: '333333' }),
    mkPage({ id: 'thu-ha', name: 'Thu Hà', graphId: '444444' }),
  ];
  const bank = [
    { id: 'nb1', text: 'làm mày quy trình mấy bước vậy.', enabled: true, used: false },
    { id: 'nb2', text: 'sau làm kiêng makeup mấy ngày vậy.', enabled: true, used: false },
    { id: 'nb3', text: 'đặt lịch cuối tuần còn suất không.', enabled: true, used: false },
    { id: 'nb4', text: 'chi nhánh nào gần nhà nhất vậy.', enabled: true, used: false },
  ];
  const st = mkStream({ pages, bank, bankRatio: 100, spacingMin: 45, spacingMax: 45,
    queue: [mkItem({ id: 'sent-huong-lan', pageId: 'huong-lan', pageName: 'Hương Lan',
      text: 'làm mày bao lâu thì bong vậy.', status: 'sent', sentAt: Date.now() - 60e3,
      createdAt: Date.now() - 120e3, scheduledAt: Date.now() - 60e3 })] });
  const made = await T.genQueue(st, 'host nói ưu đãi phun xăm mày hôm nay, cách chăm sóc mỗi ngày và đặt lịch cuối tuần', 'auto-stt', { count: 2 });
  assert.equal(made.length, 2);
  assert.equal(made[0].pageId, null, 'pending chưa gán Page thật'); assert.notEqual(made[0].suggestedPageId, 'huong-lan', 'Page vừa gửi không gửi tiếp ngay');
  assert.notEqual(made[0].suggestedPageId, made[1].suggestedPageId, 'hai comment trong lô khác Page dự kiến');
  const more = await T.genQueue(st, 'host nói tiếp chăm sóc sau phun xăm mày, kiêng makeup và đặt lịch cuối tuần', 'auto-stt', { count: 1 });
  assert.equal(more.length, 1);
  assert.ok(![made[0].suggestedPageId, made[1].suggestedPageId].includes(more[0].suggestedPageId),
    'giãn vòng qua Page chưa dùng gần đây trước khi quay lại');
  const sequence = ['huong-lan', ...made.map(x => x.suggestedPageId), more[0].suggestedPageId];
  for (let i = 1; i < sequence.length; i++) assert.notEqual(sequence[i], sequence[i - 1]);
});
test('chống lặp ý: câu diễn đạt khác nhưng cùng ý/dịch vụ trong cửa sổ gần bị chặn', () => {
  assert.equal(T.isRecentDuplicateText('phun mày đau nhiều không e.',
    ['làm mày có đau không chị.']), true);
  assert.equal(T.isRecentDuplicateText('làm mày bao lâu thì bong vậy.',
    ['làm mày có đau không chị.']), false, 'khác ý định vẫn được hỏi tiếp');
  assert.match(T.recentDuplicateError('deal này trả góp được không chị.',
    ['ưu đãi hôm nay còn bao nhiêu vậy chị.']), /lặp|giá/);
});
test('chống lặp: dispatch kiểm tra lại trùng ý dù QC lúc sinh đã đạt, không gọi Graph', async () => {
  let fetchCalls = 0;
  T.setFetch(async () => { fetchCalls++; return { ok: true, json: async () => ({ id: 'x' }) }; });
  const pages = [mkPage({ id: 'p1', name: 'Hương Lan' }), mkPage({ id: 'p2', name: 'Thu Hà' })];
  const price = mkStream({ mode: 'eaa_live', liveObjectId: '123456789', pages,
    queue: [mkItem({ id: 'sent-price', pageId: 'p2', pageName: 'Thu Hà',
      text: 'ưu đãi hôm nay còn bao nhiêu vậy chị.', status: 'sent',
      sentAt: Date.now() - 60e3, createdAt: Date.now() - 120e3 })] });
  const priceItem = mkItem({ id: 'pending-price', text: 'deal này trả góp được không chị.' });
  price.queue.push(priceItem);
  const r1 = await T.dispatch(price, priceItem, { save: async () => {} });
  assert.equal(r1.cancelled, true); assert.equal(priceItem.status, 'cancelled');
  assert.match(priceItem.error, /Chống lặp/);

  const pain = mkStream({ mode: 'eaa_live', liveObjectId: '123456789', pages,
    queue: [mkItem({ id: 'sent-pain', pageId: 'p2', pageName: 'Thu Hà',
      text: 'làm mày có đau không chị.', status: 'sent',
      sentAt: Date.now() - 60e3, createdAt: Date.now() - 120e3 })] });
  const painItem = mkItem({ id: 'pending-pain', text: 'phun mày đau nhiều không e.' });
  pain.queue.push(painItem);
  const r2 = await T.dispatch(pain, painItem, { save: async () => {} });
  assert.equal(r2.cancelled, true); assert.equal(painItem.status, 'cancelled');
  assert.equal(fetchCalls, 0, 'comment trùng bị huỷ trước Graph, không gửi thừa');
});
test('chống lặp Page: dispatch gán Page khác nếu Page được gán vừa gửi comment trước', async () => {
  const pages = [
    mkPage({ id: 'huong-lan', name: 'Hương Lan', graphId: '111111' }),
    mkPage({ id: 'thu-ha', name: 'Thu Hà', graphId: '444444' }),
    mkPage({ id: 'lan-nguyen', name: 'Lan Nguyen Tran', graphId: '222222' }),
  ];
  const st = mkStream({ pages, queue: [mkItem({ id: 'sent-1', pageId: 'huong-lan',
    pageName: 'Hương Lan', text: 'chi nhánh nào gần nhà nhất vậy.', status: 'sent',
    sentAt: Date.now() - 60e3, createdAt: Date.now() - 120e3 })] });
  const item = mkItem({ id: 'pending-1', pageId: 'huong-lan', pageName: 'Hương Lan',
    text: 'đặt lịch cuối tuần còn suất không.' });
  st.queue.push(item);
  const r = await T.dispatch(st, item, { save: async () => {} });
  assert.equal(r.ok, true); assert.equal(item.status, 'sent');
  assert.notEqual(item.pageId, 'huong-lan');
});
test('chống lặp: dispatchDue huỷ item trùng rồi gửi item hợp lệ tiếp theo cùng lượt', async () => {
  const pages = [mkPage({ id: 'p1', name: 'Hương Lan' }), mkPage({ id: 'p2', name: 'Thu Hà' })];
  const st = mkStream({ runState: 'running', pages, spacingMin: 45, spacingMax: 45,
    queue: [mkItem({ id: 'sent-price', pageId: 'p2', pageName: 'Thu Hà',
      text: 'ưu đãi hôm nay còn bao nhiêu vậy chị.', status: 'sent',
      sentAt: Date.now() - 60e3, createdAt: Date.now() - 120e3 })] });
  const dup = mkItem({ id: 'due-dup', text: 'deal này trả góp được không chị.',
    scheduledAt: Date.now() - 2000, createdAt: Date.now() - 3000 });
  const ok = mkItem({ id: 'due-ok', pageId: 'p2', pageName: 'Thu Hà',
    text: 'đặt lịch cuối tuần còn suất không.',
    scheduledAt: Date.now() - 1000, createdAt: Date.now() - 2000 });
  st.queue.push(dup, ok);
  const r = await T.dispatchDue(st, { save: async () => {} });
  assert.equal(dup.status, 'cancelled');
  assert.equal(ok.status, 'sent');
  assert.equal(r.dispatched, 1);
});
test('chống lặp TikTok: claim gán username khác nếu username vừa gửi comment trước', () => {
  const st = Object.assign(T.streamDef('tiktok'), { runState: 'running', mode: 'dry_run',
    liveUrl: 'https://www.tiktok.com/@shop.live/live', spacingMin: 45, spacingMax: 45,
    pages: [
      mkPage({ id: 'tt1', name: 'Acc One', username: 'acc.one', url: 'https://www.tiktok.com/@acc.one', token: '', graphId: '' }),
      mkPage({ id: 'tt2', name: 'Acc Two', username: 'acc.two', url: 'https://www.tiktok.com/@acc.two', token: '', graphId: '' }),
    ],
    queue: [mkItem({ id: 'tt-sent', pageId: 'tt1', pageName: 'Acc One',
      text: 'chi nhánh nào gần nhà nhất vậy.', status: 'sent',
      sentAt: Date.now() - 60e3, createdAt: Date.now() - 120e3 })] });
  const item = mkItem({ id: 'tt-pending', pageId: 'tt1', pageName: 'Acc One',
    text: 'đặt lịch cuối tuần còn suất không.' });
  st.queue.push(item);
  const claim = T.claimTikTokJob(st, {});
  assert.equal(claim.items.length, 1);
  assert.equal(item.pageId, 'tt2');
});

test('hủy pending theo thời gian setup: chỉ hủy comment, Page giữ lượt/quota/cooldown', async () => {
  const nowMs = Date.now();
  const page = mkPage({ id: 'p-turn', name: 'Page Giữ Lượt', sentCount: 7,
    lastUsedAt: nowMs - 3600e3, lastAssignedAt: nowMs - 3600e3, cooldownUntil: 0 });
  const before = { sentCount: page.sentCount, lastUsedAt: page.lastUsedAt,
    lastAssignedAt: page.lastAssignedAt, cooldownUntil: page.cooldownUntil };
  const st = mkStream({ pendingCancelAfterSec: 90, pages: [page], hourlyLimit: 1,
    queue: [mkItem({ id: 'expire-me', pageId: null, pageName: '',
      suggestedPageId: 'p-turn', suggestedPageName: 'Page Giữ Lượt',
      createdAt: nowMs - 91e3, scheduledAt: nowMs - 1000, expiresAt: nowMs - 1000 })] });
  T.pruneStream(st, nowMs);
  assert.equal(st.queue[0].status, 'cancelled');
  assert.equal(st.queue[0].pageId, null);
  assert.match(st.queue[0].error, /quá 1 phút 30 giây.*không mất lượt Page/);
  assert.deepEqual({ sentCount: page.sentCount, lastUsedAt: page.lastUsedAt,
    lastAssignedAt: page.lastAssignedAt, cooldownUntil: page.cooldownUntil }, before,
    'hủy comment không chạm quota/cooldown/lượt Page');
  // Comment tiếp theo vẫn dùng đúng Page đó và chỉ lúc dispatch mới gán thật.
  const next = mkItem({ id: 'next-turn', pageId: null, pageName: '',
    suggestedPageId: 'p-turn', suggestedPageName: 'Page Giữ Lượt',
    text: 'đặt lịch cuối tuần còn suất không.', createdAt: nowMs, scheduledAt: nowMs - 1000 });
  st.queue.push(next);
  const r = await T.dispatch(st, next, { save: async () => {} });
  assert.equal(r.ok, true); assert.equal(next.pageId, 'p-turn');
  assert.equal(page.sentCount, before.sentCount + 1, 'quota chỉ tăng khi gửi thật');
});

test('pending không khóa Page: sinh comment chỉ gợi ý, Page tắt/xóa không hủy comment', async () => {
  const pages = [mkPage({ id: 'pa', name: 'Page A' }), mkPage({ id: 'pb', name: 'Page B' })];
  const st = mkStream({ pages, bankRatio: 100, spacingMin: 45, spacingMax: 45,
    bank: [{ id: 'b1', text: 'đặt lịch cuối tuần còn suất không.', enabled: true, used: false }] });
  const made = await T.genQueue(st, 'host nói đặt lịch cuối tuần và chăm sóc sau làm', 'auto-stt', { count: 1 });
  assert.equal(made.length, 1);
  assert.equal(made[0].pageId, null, 'pending chưa gán Page thật');
  assert.ok(made[0].suggestedPageId);
  assert.equal(pages[0].lastAssignedAt || 0, 0);
  assert.equal(pages[1].lastAssignedAt || 0, 0);
  // Page gợi ý tắt trước dispatch: comment không bị hủy vì Page, gán Page còn lại lúc gửi.
  const suggested = pages.find(p => p.id === made[0].suggestedPageId);
  suggested.enabled = false;
  made[0].scheduledAt = Date.now() - 1000;
  const r = await T.dispatch(st, made[0], { save: async () => {} });
  assert.equal(r.ok, true);
  assert.notEqual(made[0].pageId, suggested.id);
  assert.equal(made[0].status, 'sent');
});

test('setup thời gian hủy pending lưu qua saveSettings và UI Bước 4 có phút/giây', async () => {
  const store = freshStore(); const cookie = await login();
  const r = await call({ action: 'saveSettings', stream: 'fb', pendingCancelAfterSec: 150 }, { cookie });
  assert.equal(r.code, 200);
  assert.equal(store.state.data['admin@test.vn'].fb.pendingCancelAfterSec, 150);
  assert.equal(r.json.fb.pendingCancelAfterSec, 150);
  const fs = await import('node:fs');
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  assert.match(html, /Hủy comment chờ theo thời gian/);
  assert.match(html, /pendingCancelMin/);
  assert.match(html, /pendingCancelSec/);
  assert.match(html, /không mất lượt gửi, quota hay cooldown của Page/);
  assert.match(html, /gán Page lúc gửi/);
});

test('Prompt Gemini + luật cứng: mọi comment kết thúc đúng một dấu chấm cuối câu', async () => {
  assert.match(T.DEFAULT_GEMINI_PROMPT, /ĐIỀU KIỆN BẮT BUỘC: mọi comment phải kết thúc bằng đúng một dấu chấm cuối câu/);
  assert.match(T.normalizeGeminiPrompt('Ưu tiên hỏi trải nghiệm.'), /dấu chấm cuối câu/);
  const prompt = T.buildGeminiPrompt({ text: 'host nói phun xăm mày hôm nay', count: 1, page: mkPage(), customPrompt: 'Hỏi ngắn thôi' });
  assert.match(prompt, /ĐIỀU KIỆN BẮT BUỘC: mọi comment phải kết thúc bằng đúng một dấu chấm cuối câu/);
  assert.equal(T.qcComment('làm mày có đau không chị', {}).pass, false);
  assert.match(T.qcComment('làm mày có đau không chị', {}).reasons.join(' '), /dấu chấm cuối câu/);
  const st = mkStream({ pages: [mkPage()], bankRatio: 100, spacingMin: 45, spacingMax: 45,
    bank: [{ id: 'bp1', text: 'đặt lịch cuối tuần còn suất không', enabled: true, used: false }] });
  const made = await T.genQueue(st, 'host nói đặt lịch cuối tuần và chăm sóc sau làm', 'auto-stt', { count: 1 });
  assert.equal(made.length, 1);
  assert.ok(made[0].text.endsWith('.') && !made[0].text.endsWith('..'), made[0].text);
  const fs = await import('node:fs');
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  assert.match(html, /Điều kiện bắt buộc:<\/b> mọi comment phải kết thúc bằng đúng một dấu chấm cuối câu/);
});

test('toggle Chạy/Tắt: tắt hẳn báo worker tắt theo, heartbeat không làm giả sống, chạy lại mới bật worker', async () => {
  const st = mkStream({ runState: 'running', workerDesiredState: 'running', mode: 'dry_run',
    liveUrl: 'https://www.facebook.com/page/videos/123456789/', liveObjectId: '123456789',
    workerLastSeenAt: Date.now(), workerStatus: 'transcript',
    pages: [mkPage({ verificationStatus: 'verified' })], queue: [mkItem({ id: 'q-toggle' })] });
  const store = freshStore({ users: {}, data: { 'admin@test.vn': { fb: st, tiktok: T.streamDef('tiktok') } } });
  const cookie = await login();
  let r = await call({ action: 'setRun', stream: 'fb', state: 'stopped' }, { cookie });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.equal(r.json.fb.runState, 'stopped');
  assert.equal(r.json.fb.workerDesiredState, 'stopped');
  assert.equal(r.json.fb.health.workerShouldStop, true);
  assert.equal(r.json.fb.health.workerStoppedByTool, true);
  assert.equal(store.state.data['admin@test.vn'].fb.queue[0].status, 'cancelled');
  const seenBefore = store.state.data['admin@test.vn'].fb.workerLastSeenAt;
  r = await call({ action: 'workerHeartbeat', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', status: 'transcript' });
  assert.equal(r.json.workerShouldStop, true);
  assert.equal(r.json.config.workerDesiredState, 'stopped');
  assert.equal(store.state.data['admin@test.vn'].fb.workerLastSeenAt, seenBefore, 'heartbeat khi tắt không cập nhật sống giả');
  r = await call({ action: 'workerPeek', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb' });
  assert.equal(r.json.workerShouldStop, true);
  r = await call({ action: 'workerTranscript', key: 'worker-secret', email: 'admin@test.vn', stream: 'fb', text: 'host đang nói', chunkId: 'chunk-off' });
  assert.equal(r.json.workerShouldStop, true);
  assert.equal(r.json.transcriptSaved, false);
  // Bấm Chạy tool lại: workerDesiredState=running để watcher bật worker.
  r = await call({ action: 'setRun', stream: 'fb', state: 'running' }, { cookie });
  assert.equal(r.code, 200, JSON.stringify(r.json));
  assert.equal(r.json.fb.runState, 'running');
  assert.equal(r.json.fb.workerDesiredState, 'running');
  assert.equal(r.json.fb.health.workerShouldStop, false);
  const fs = await import('node:fs');
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  assert.match(html, /id="btnRun" onclick="toggleRun\(\)">▶ Chạy tool/);
  assert.match(html, /st\.runState==='running'\?'⏻ Tắt tool':'▶ Chạy tool'/);
  assert.match(html, /ĐÃ TẮT THEO TOOL/);
  assert.doesNotMatch(html, /id="btnStop"/);
});
