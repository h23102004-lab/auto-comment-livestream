import crypto from 'crypto';
import { databaseConfigured, loadPostgresState, savePostgresState } from './db.js';
export const maxDuration = 60;
const FILE = 'state-auto-cmt.json';
const envValue = name => String(process.env[name] || '').trim().replace(/^(['"])(.*)\1$/, '$2').trim();
const ACCOUNTS = {};
// Nhiều admin hệ thống: ADMIN_EMAIL (cũ, 1 email) + ADMIN_EMAILS (danh sách
// phân tách bằng dấu phẩy/chấm phẩy/khoảng trắng). Cả hai đều chốt quyền admin.
function adminEmails() {
  const raw = `${envValue('ADMIN_EMAIL')},${envValue('ADMIN_EMAILS')}`;
  return [...new Set(raw.split(/[,;\s]+/).map(x => x.trim().toLowerCase()).filter(Boolean))];
}
for (const email of adminEmails()) ACCOUNTS[email] = 'admin';
if (envValue('USER2_EMAIL')) ACCOUNTS[envValue('USER2_EMAIL').toLowerCase()] = 'user';
const id = () => crypto.randomUUID();
function maskEmail(email) { const [name, domain] = String(email || '').split('@'); return domain ? `${(name || '').slice(0, 1)}***@${domain}` : '***'; }
function effectiveAccounts(s) {
  const out = { ...ACCOUNTS };
  for (const [email, user] of Object.entries(s?.users || {})) {
    if (user?.role === 'admin' || user?.role === 'user') out[email.toLowerCase()] = user.role;
  }
  // ADMIN_EMAIL/ADMIN_EMAILS là nguồn chốt quyền admin: role cũ trong DB
  // (vd mặc định 'user' lúc migration) không được hạ quyền admin hệ thống.
  for (const email of adminEmails()) out[email] = 'admin';
  return out;
}
function accountRole(s, email) { return effectiveAccounts(s)[String(email || '').toLowerCase()] || null; }
function auditAdmin(s, actor, action, target = '', detail = '') {
  s.adminAudit ||= []; s.adminVersions ||= [];
  s.adminAudit.unshift({ id: id(), at: now(), actor: maskEmail(actor), action, target: String(target || '').slice(0, 200), detail: String(detail || '').slice(0, 300) });
  s.adminAudit = s.adminAudit.slice(0, 500);
}
const now = () => Date.now();
const SESSION_MS = 12 * 3600e3; // phiên 12 giờ (patch Claude P0)
const MAX_ATTEMPTS = 3;
const CLAIM_LEASE_MS = 5 * 60e3;      // dispatching quá hạn này coi như crash -> thu hồi
const WORKER_LEASE_MS = 2 * 60e3;     // lease cho worker TikTok pull
const RATIO_WINDOW = 20;
const DEFAULT_PENDING_CANCEL_AFTER_SEC = 300; // mặc định hủy comment pending sau 5 phút
const MIN_PENDING_CANCEL_AFTER_SEC = 30;
const MAX_PENDING_CANCEL_AFTER_SEC = 3600;
const QUEUE_TTL_MS = DEFAULT_PENDING_CANCEL_AFTER_SEC * 1000; // tương thích export/test cũ
const GRAPH_TIMEOUT_MS = 10000;
const MAX_PAGES = 200;              // quy mô dự kiến ~80 Page, chừa trần an toàn
const MAX_BANK = 5000;
const MAX_PENDING = 5;              // chị chốt: hàng đợi giữ tối đa 5 comment chờ
const BACKLOG_HORIZON_MS = QUEUE_TTL_MS; // mặc định; genQueue dùng pendingCancelAfterSec của luồng
const COORD_PAGE_LEASE_MS = 10 * 60e3; // giữ Page đích cho 1 tài khoản trên 1 live; hết hạn tự nhả
const COORD_TRANSCRIPT_WINDOW_MS = 90e3; // cùng transcript/worker lặp trong cửa sổ này chỉ sinh 1 lần/tài khoản
const COORD_CONTENT_WINDOW_MS = 30 * 60e3; // chống trùng nội dung giữa các tài khoản cùng live // không hẹn comment xa hơn 12 phút (host đã đổi chủ đề)              // tỉ lệ kho/host tính trên cửa sổ gần nhất, không cộng dồn vĩnh viễn

/* ---------- store (Postgres; Blob là nguồn migration/rollback, test inject qua _test.setStore) ---------- */
let storeOverride = null, fetchOverride = null, mailSenderOverride = null;
const stateEtags = new WeakMap(); // state object -> ETag Blob lúc load (optimistic concurrency)
const doFetch = (...a) => (fetchOverride || fetch)(...a);
const graphFetch = (url, opts = {}) => doFetch(url, { ...opts, signal: opts.signal || AbortSignal.timeout(GRAPH_TIMEOUT_MS) });
// Phân loại lỗi Graph dùng chung verify + dispatch (fix tận gốc 29/12):
// permission #10 (quyền đọc != quyền comment), object 100/33 (ID sai/không
// load được), token hỏng, rate-limit, còn lại là lỗi thường/mạng.
function classifyGraphError(code, subcode, message) {
  const msg = String(message || '');
  if (code === 10 || /does not have permission|missing permissions/i.test(msg)) return 'permission';
  if ((code === 100 && subcode === 33) || /unsupported post request|object with id .* does not exist/i.test(msg)) return 'object_not_found';
  if ([190, 102, 463, 467].includes(code)) return 'token_invalid';
  if ([4, 17, 32, 613, 80004].includes(code)) return 'rate_limit';
  return 'other';
}
const GRAPH_KIND_LABEL = { permission: 'thiếu quyền Graph (#10)', object_not_found: 'mã live không tồn tại/không load được (100/33)', token_invalid: 'token Page hỏng/hết hạn', rate_limit: 'Graph rate-limit', other: 'lỗi Graph/mạng' };
const isStateConflict = e => e?.code === 'STATE_CONFLICT'
  || /etag|if-?match|precondition|conflict|already exists/i.test(String(e?.message || e || ''));
// Blob get trả ETag yếu W/"..." nhưng put ifMatch chỉ nhận ETag mạnh
// "..." — không bỏ prefix W/ thì mọi save production đều conflict 409
// (phát hiện test live 23/12: workerConfig/Heartbeat 409 liên tục).
const strongEtag = e => (e ? String(e).replace(/^W\//, '') : null);
async function loadBlobState() {
  const { get } = await import('@vercel/blob');
  try {
    const r = await get(FILE, { access: 'private', useCache: false });
    if (!r) { const s = { users: {}, data: {} }; stateEtags.set(s, null); return s; }
    const s = JSON.parse(await new Response(r.stream).text());
    stateEtags.set(s, strongEtag(r.blob?.etag));
    return s;
  } catch (e) {
    if (!e || /not.?found|404/i.test(String(e.message || e))) {
      const s = { users: {}, data: {} }; stateEtags.set(s, null); return s;
    }
    throw e;
  }
}
async function backupBlobState(state) {
  const { put } = await import('@vercel/blob');
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  await put(`backups/state-auto-cmt-before-postgres-${stamp}.json`, JSON.stringify(state), {
    access: 'private', addRandomSuffix: false, contentType: 'application/json', cacheControlMaxAge: 0,
  });
}
async function load() {
  if (storeOverride) return storeOverride.load();
  if (databaseConfigured()) {
    return loadPostgresState({ loadBlobState, backupBlobState });
  }
  return loadBlobState();
}
async function save(s) {
  if (storeOverride) return storeOverride.save(s);
  if (databaseConfigured()) return savePostgresState(s);
  const { put } = await import('@vercel/blob');
  const etag = stateEtags.get(s);
  try {
    // Ghi có điều kiện theo ETag: instance khác đã ghi trước thì put bị từ chối
    // thay vì ghi đè lặng lẽ. Chưa có blob (etag null) thì chỉ tạo mới, không đè.
    const r = await put(FILE, JSON.stringify(s), {
      access: 'private', addRandomSuffix: false, contentType: 'application/json', cacheControlMaxAge: 0,
      ...(etag ? { ifMatch: etag } : { allowOverwrite: false }),
    });
    if (r?.etag) stateEtags.set(s, r.etag);
    return r;
  } catch (e) {
    if (isStateConflict(e)) {
      const err = Error('State đã thay đổi bởi tiến trình khác, hãy thử lại');
      err.code = 'STATE_CONFLICT'; throw err;
    }
    throw e;
  }
}
// Mutex trong 1 instance + transaction Postgres khóa theo version từng row
// giữa các instance (Blob fallback vẫn ghi có điều kiện theo ETag).
// Xung đột version/ETag: action an toàn phát lại (không dispatch Graph, hoặc có
// idempotency như chunkId/claimId) được server tự load state mới và chạy lại
// tối đa 4 lần thay vì trả 409 cho người dùng/worker. Action dispatch trực
// tiếp (dispatchDue/dispatchOne/addTranscript/setRun/cron/login) không phát
// lại để tránh gửi comment kế tiếp phá giãn cách hoặc nhân đôi transcript;
// các action đó vẫn nhận 409 retryable và nhịp poll/heartbeat sau sẽ quét tiếp.
// Riêng Dừng khẩn cấp tự load/ghi lại nhiều lần ngoài mutex (xem emergencyStop).
let chain = Promise.resolve();
function withLock(fn) { const run = chain.then(fn, fn); chain = run.then(() => {}, () => {}); return run; }

/* ---------- crypto: token AES-GCM, mật khẩu scrypt, session exp+revoke ---------- */
const authSecret = () => process.env.AUTH_SECRET || process.env.TOKEN_KEY || process.env.TOKEN_ENC_KEY || '';
const encKey = () => crypto.createHash('sha256').update(process.env.TOKEN_KEY || process.env.TOKEN_ENC_KEY || process.env.AUTH_SECRET || '').digest();
const isEncrypted = t => typeof t === 'string' && t.startsWith('enc:v1:');
function encryptToken(plain) {
  if (!plain) return '';
  if (isEncrypted(plain)) return plain;
  const iv = crypto.randomBytes(12);
  const c = crypto.createCipheriv('aes-256-gcm', encKey(), iv);
  const ct = Buffer.concat([c.update(String(plain), 'utf8'), c.final()]);
  return `enc:v1:${iv.toString('base64url')}:${c.getAuthTag().toString('base64url')}:${ct.toString('base64url')}`;
}
function decryptToken(stored) {
  if (!stored) return '';
  if (!isEncrypted(stored)) return String(stored); // plaintext cũ, sẽ migrate khi normalizeState
  const [, , iv, tag, ct] = stored.split(':');
  // Thử TOKEN_KEY mới trước, rồi khóa cũ: thêm TOKEN_KEY không làm mất token đã mã hoá bằng khóa cũ
  const secrets = [...new Set([process.env.TOKEN_KEY, process.env.TOKEN_ENC_KEY, process.env.AUTH_SECRET].filter(Boolean))];
  for (const secret of secrets) {
    try {
      const key = crypto.createHash('sha256').update(secret).digest();
      const d = crypto.createDecipheriv('aes-256-gcm', key, Buffer.from(iv, 'base64url'));
      d.setAuthTag(Buffer.from(tag, 'base64url'));
      return Buffer.concat([d.update(Buffer.from(ct, 'base64url')), d.final()]).toString('utf8');
    } catch { /* thử khóa tiếp */ }
  }
  return '';
}
function hashPassword(p) {
  const salt = crypto.randomBytes(16);
  const h = crypto.scryptSync(String(p), salt, 64, { N: 16384, r: 8, p: 1 });
  return `scrypt$${salt.toString('base64')}$${h.toString('base64')}`;
}
const legacyHash = p => crypto.createHash('sha256').update(p + process.env.AUTH_SECRET).digest('hex');
// -> {ok, legacy} ; legacy=true nghĩa hash cũ sha256, login đúng thì migrate sang scrypt
function verifyPassword(p, stored) {
  if (!stored) return { ok: false };
  if (stored.startsWith('scrypt$')) {
    const [, salt, h] = stored.split('$');
    const calc = crypto.scryptSync(String(p || ''), Buffer.from(salt, 'base64'), 64, { N: 16384, r: 8, p: 1 });
    const exp = Buffer.from(h, 'base64');
    return { ok: calc.length === exp.length && crypto.timingSafeEqual(calc, exp) };
  }
  const a = Buffer.from(legacyHash(p || '')), b = Buffer.from(stored);
  return { ok: a.length === b.length && crypto.timingSafeEqual(a, b), legacy: true };
}
const sign = payload => crypto.createHmac('sha256', authSecret()).update(payload).digest('hex');
function makeSession(email, at = now(), authLevel = 'password') {
  const payload = `${email}|${at}|${at + SESSION_MS}|${id()}|${authLevel}`;
  return `${payload}|${sign(payload)}`;
}
function parseSession(token, s, at = now()) {
  const parts = String(token || '').split('|');
  if (parts.length !== 5 && parts.length !== 6) return null;
  const [email, iat, exp, jti] = parts;
  const authLevel = parts.length === 6 ? parts[4] : 'password';
  const sig = parts[parts.length - 1];
  if (!email || !accountRole(s, email) || s?.users?.[email]?.disabled) return null;
  const expect = sign(parts.slice(0, -1).join('|'));
  const a = Buffer.from(sig || ''), b = Buffer.from(expect);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  if (!(+exp > at)) return null;
  if (s?.revokedSessions?.[jti]) return null;
  if (s?.users?.[email]?.sessionsRevokedBefore && +iat < s.users[email].sessionsRevokedBefore) return null;
  return { email, iat: +iat, exp: +exp, jti, authLevel };
}
function auth(req, s) {
  const m = (req.headers.cookie || '').match(/session=([^;]+)/);
  if (!m) return null;
  try { return parseSession(decodeURIComponent(m[1]), s); } catch { return null; }
}
function safeEq(a, b) {
  if (!a || !b) return false;
  const x = Buffer.from(String(a)), y = Buffer.from(String(b));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
}

/* ---------- state / stream ---------- */
// Cố định theo chốt 23/12: mỗi transcript có nội dung sinh 1–2 comment,
// transcript rỗng/thưa/[SKIP] sinh 0. Cấu hình là trần (1 hoặc 2).
const MIN_COMMENTS_PER_TRANSCRIPT = 1;
const MAX_COMMENTS_PER_TRANSCRIPT = 2;
const clampCommentLimit = (v, fallback = MAX_COMMENTS_PER_TRANSCRIPT) => {
  const n = Number(v);
  return Math.max(MIN_COMMENTS_PER_TRANSCRIPT,
    Math.min(MAX_COMMENTS_PER_TRANSCRIPT, Number.isFinite(n) && n > 0 ? Math.round(n) : fallback));
};
// 23/12/2026: gemini-2.5-flash trả 404 "no longer available to new users"
// với project/key mới. Flash Lite là model thay thế Google chỉ định; nếu
// model cấu hình vẫn 404, server tự ListModels và chuyển sang Flash khả dụng.
const DEFAULT_GEMINI_MODEL = 'gemini-3.5-flash-lite';
const DEPRECATED_GEMINI_MODELS = { 'gemini-2.5-flash': DEFAULT_GEMINI_MODEL };
const validGeminiModel = v => {
  const raw = String(v || process.env.GEMINI_MODEL || DEFAULT_GEMINI_MODEL).trim().replace(/^models\//i, '');
  const m = DEPRECATED_GEMINI_MODELS[raw.toLowerCase()] || raw;
  return /^[a-z0-9][a-z0-9._-]{1,80}$/i.test(m) ? m : DEFAULT_GEMINI_MODEL;
};
function normalizeServiceFocus(v) {
  const o = v && typeof v === 'object' ? v : {};
  return {
    id: String(o.id || '').trim().slice(0, 80),
    enabled: o.enabled !== false,
    isPrimary: !!o.isPrimary,
    weight: Math.max(1, Math.min(100, Math.round(Number(o.weight) || 50))),
    name: String(o.name || '').replace(/\s+/g, ' ').trim().slice(0, 160),
    benefits: String(o.benefits || '').replace(/\s+/g, ' ').trim().slice(0, 500),
    audience: String(o.audience || '').replace(/\s+/g, ' ').trim().slice(0, 300),
    sampleQuestions: String(o.sampleQuestions || '').trim().slice(0, 1200),
  };
}
function normalizeServiceFocusList(v, legacy = null) {
  let raw = Array.isArray(v) ? v : [];
  if (!raw.length && legacy?.name) raw = [{ ...legacy, isPrimary: true, weight: 100 }];
  const seen = new Set();
  const list = raw.map((x, i) => {
    const f = normalizeServiceFocus(x);
    f.id = f.id || ('svc' + (i + 1));
    if (seen.has(f.id)) f.id = f.id + '-' + (i + 1);
    seen.add(f.id);
    return f;
  }).filter(f => f.name).slice(0, 12);
  if (list.length && !list.some(f => f.isPrimary)) list[0].isPrimary = true;
  let primarySeen = false;
  for (const f of list) { if (f.isPrimary && primarySeen) f.isPrimary = false; if (f.isPrimary) primarySeen = true; }
  return list;
}
function activeServiceFocusList(st) {
  return normalizeServiceFocusList(st?.serviceFocusList, st?.serviceFocus).filter(f => f.enabled);
}
function primaryServiceFocus(st) {
  const list = activeServiceFocusList(st);
  return list.find(f => f.isPrimary) || list[0] || null;
}
function activeServiceFocus(st) { return primaryServiceFocus(st); }
function serviceMentionScore(name, text) {
  const norm = x => String(x || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd');
  const n = norm(name), t = norm(text);
  if (!n || !t) return 0;
  if (t.includes(n)) return 100;
  const words = n.split(/\s+/).filter(w => w.length >= 3);
  return words.filter(w => t.includes(w)).length * 20;
}
function pickServiceFocus(st, text = '', recentComments = []) {
  const list = activeServiceFocusList(st);
  if (!list.length) return null;
  const mentioned = list.map(f => ({ f, score: serviceMentionScore(f.name, text) })).filter(x => x.score >= 40)
    .sort((a, b) => b.score - a.score || b.f.weight - a.f.weight);
  if (mentioned.length) return mentioned[0].f;
  const recent = (recentComments || []).slice(0, 12).join(' \n ');
  return list.map(f => {
    const hits = (recentComments || []).slice(0, 12).filter(c => serviceMentionScore(f.name, c) >= 40).length;
    return { f, score: f.weight + (f.isPrimary ? 15 : 0) - hits * 35 };
  }).sort((a, b) => b.score - a.score)[0].f;
}
function syncServiceFocus(st) {
  st.serviceFocusList = normalizeServiceFocusList(st.serviceFocusList, st.serviceFocus);
  const primary = st.serviceFocusList.find(f => f.enabled && f.isPrimary) || st.serviceFocusList.find(f => f.enabled) || st.serviceFocusList[0];
  st.serviceFocus = primary ? normalizeServiceFocus(primary) : normalizeServiceFocus(null);
  return st;
}
const DEFAULT_GEMINI_PROMPT = [
  'Viết comment như khách thật đang xem livestream, ngắn, tự nhiên, chỉ hỏi đúng một ý.',
  'Luôn bám dịch vụ cố định đã setup và nội dung host vừa nói; host nói giá thì ưu tiên hỏi trải nghiệm, quy trình, đau/sưng, kết quả, chăm sóc sau làm hoặc đặt lịch.',
  'Hỏi giá tối đa 1/5 comment, không lặp ý/cấu trúc với comment gần đây.',
  'Giữ đúng persona, cặp xưng hô và kiểu gõ của Page; không tự tư vấn, báo giá hay trả lời thay host.',
  'ĐIỀU KIỆN BẮT BUỘC: mọi comment phải kết thúc bằng đúng một dấu chấm cuối câu (.).',
].join('\n');
const GEMINI_PERIOD_RULE = 'ĐIỀU KIỆN BẮT BUỘC: mọi comment phải kết thúc bằng đúng một dấu chấm cuối câu (.).';
function normalizeGeminiPrompt(v) {
  let text = String(v || '').trim().slice(0, 4000);
  if (!text) return DEFAULT_GEMINI_PROMPT;
  if (!/dấu chấm cuối câu/i.test(text)) text = (text + '\n' + GEMINI_PERIOD_RULE).slice(0, 4000);
  return text;
}
function streamDef(platform) {
  return {
    platform, liveUrl: '', liveObjectId: '', liveCoordKey: '', liveTitle: '', liveSlug: '', liveNeedsResolve: false,
    liveObjectVerifyStatus: 'unverified', liveObjectVerifyError: '', liveObjectVerifyAt: 0, liveObjectVerifyReason: '', liveObjectVerifyTrace: [],
    lastDispatchError: null,
    runState: 'stopped', workerDesiredState: 'stopped', workerStopRequestedAt: 0, workerLastSeenAt: 0, workerStatus: 'stopped-by-tool', mode: 'dry_run', bankRatio: 50, bank: [], bankUpdatedAt: 0, pages: [],
    queue: [], transcripts: [], logs: [], spacingMin: 45, spacingMax: 90, hourlyLimit: 30, pendingCancelAfterSec: DEFAULT_PENDING_CANCEL_AFTER_SEC,
    lastPageIdx: -1, hostCount: 0, bankCount: 0, sessionStartedAt: 0, lastScheduledAt: 0, resetAt: 0,
    autoApprove: true, autoChunkSec: 20, autoSttEngine: 'faster-whisper', autoCommentsPerChunk: 2,
    commentsPerTranscript: 2, lowercaseStart: true, speed: 1,
    defaultPersonaKnowledge: 'low', defaultPersonaSpelling: 'natural',
    serviceFocus: { enabled: true, isPrimary: true, weight: 100, name: '', benefits: '', audience: '', sampleQuestions: '' },
    serviceFocusList: [],
    geminiPrompt: DEFAULT_GEMINI_PROMPT,
    geminiApiKey: '', geminiKeyLast4: '', geminiModel: DEFAULT_GEMINI_MODEL,
    savedAt: { live: 0, pages: 0, bank: 0, settings: 0, worker: 0, ai: 0, rules: 0, service: 0 },
    rules: [['chị', ['cj', 'c']], ['anh', ['a']], ['em', ['e']], ['không', ['ko', 'k', 'kh']],
      ['mình', ['mk']], ['được', ['đc']], ['với', ['vs']], ['luôn', ['lun']]]
      .map((r, i) => ({ id: 'r' + i, fromText: r[0], toText: r[1][0], toVariants: r[1], enabled: true })),
  };
}
function markSaved(st, ...keys) {
  st.savedAt ||= { live: 0, pages: 0, bank: 0, settings: 0, worker: 0, ai: 0, rules: 0, service: 0 };
  const at = now();
  for (const k of keys) st.savedAt[k] = at;
  if (keys.includes('live')) st.liveSavedAt = at;
  if (keys.includes('bank')) st.bankUpdatedAt = at;
  return at;
}
function setWorkerDesired(st, state) {
  st.workerDesiredState = state;
  if (state === 'stopped') {
    st.workerStopRequestedAt = now();
    st.workerStatus = 'stopped-by-tool';
  } else if (state === 'running') {
    st.workerStopRequestedAt = 0;
    if (st.workerStatus === 'stopped-by-tool') st.workerStatus = 'starting';
  } else if (state === 'paused' && st.workerStatus === 'stopped-by-tool') {
    st.workerStatus = 'paused';
  }
  return st;
}
function stopTool(st) { st.runState = 'stopped'; return setWorkerDesired(st, 'stopped'); }
function startTool(st) { st.runState = 'running'; return setWorkerDesired(st, 'running'); }
function pauseTool(st) { st.runState = 'paused'; return setWorkerDesired(st, 'paused'); }
function workerShouldStop(st) { return st.runState === 'stopped' || st.workerDesiredState === 'stopped'; }
function parseVariants(v) {
  const raw = Array.isArray(v) ? v.flatMap(x => String(x).split(/[,;/\n]/)) : String(v || '').split(/[,;/\n]/);
  return [...new Set(raw.map(x => x.trim()).filter(Boolean))].slice(0, 10);
}
function ruleVariants(r) {
  const v = parseVariants(r?.toVariants?.length ? r.toVariants : r?.toText);
  return v.length ? v : [String(r?.toText || '')].filter(Boolean);
}
function normalizePendingCancelAfterSec(v) {
  const n = Math.round(Number(v));
  return Number.isFinite(n) && n > 0
    ? Math.max(MIN_PENDING_CANCEL_AFTER_SEC, Math.min(MAX_PENDING_CANCEL_AFTER_SEC, n))
    : DEFAULT_PENDING_CANCEL_AFTER_SEC;
}
function pendingCancelAfterMs(st) { return normalizePendingCancelAfterSec(st?.pendingCancelAfterSec) * 1000; }
function formatPendingCancelAfter(sec) {
  sec = normalizePendingCancelAfterSec(sec);
  const m = Math.floor(sec / 60), r = sec % 60;
  return m && r ? `${m} phút ${r} giây` : m ? `${m} phút` : `${r} giây`;
}
function pendingExpiresAt(st, q) {
  if (Number(q?.expiresAt || 0)) return Number(q.expiresAt);
  const starts = [q?.createdAt || 0, q?.scheduledAt || 0].filter(Boolean);
  return (starts.length ? Math.min(...starts) : now()) + pendingCancelAfterMs(st);
}
function cancelPendingComment(st, q, at, error) {
  // Chỉ hủy chính comment. Không chạm sentCount/cooldown/lastUsedAt/
  // lastAssignedAt/quota của Page: Page vẫn giữ nguyên lượt cho comment sau.
  if (q.pageId && !q.suggestedPageId) { q.suggestedPageId = q.pageId; q.suggestedPageName = q.pageName || ''; }
  q.status = 'cancelled'; q.failedAt = at; q.claimedAt = 0; q.claimId = ''; q.claimExpiresAt = 0; q.retryAt = 0;
  q.pageId = null; q.pageName = '';
  if (q.coordination) q.coordination = { ...q.coordination, graphId: '', username: '', targetKey: '' };
  q.error = error;
  return q;
}
function cancelExpiredPending(st, at = now()) {
  let count = 0;
  for (const q of st.queue || []) {
    if (q.status !== 'pending') continue;
    const dueAt = Math.max(q.scheduledAt || 0, q.retryAt || 0);
    if (q.createdAt && at > pendingExpiresAt(st, q) && at >= dueAt) {
      cancelPendingComment(st, q, at,
        `Comment chờ quá ${formatPendingCancelAfter(st.pendingCancelAfterSec)}, tự hủy comment (không mất lượt Page)`);
      count++;
    }
  }
  return count;
}
function pruneStream(st, at = now()) {
  // queue: pending quá 24h -> failed (hết hạn); terminal giữ tối đa 200 và 7 ngày; tổng cap 600
  for (const q of st.queue) {
    const leaseEnd = q.claimExpiresAt || (q.claimedAt ? q.claimedAt + CLAIM_LEASE_MS : 0);
    if (q.status === 'dispatching' && leaseEnd && leaseEnd < at) {
      // Kết quả không rõ (có thể Graph/worker đã nhận): KHÔNG tự gửi lại tránh trùng
      q.status = 'failed'; q.failedAt = at; q.claimedAt = 0;
      q.error = 'Claim hết hạn, kết quả gửi không rõ — kiểm tra live trước khi gửi lại tay';
      log(st, 'warn', `Comment kẹt dispatching chuyển failed (không tự gửi lại): “${q.text}”`);
    }
  }
  cancelExpiredPending(st, at);
  const pendingSorted = st.queue.filter(q => q.status === 'pending')
    .sort((a, b) => (a.createdAt || 0) - (b.createdAt || 0));
  for (const q of pendingSorted.slice(0, Math.max(0, pendingSorted.length - MAX_PENDING))) {
    cancelPendingComment(st, q, at, 'Hàng đợi vượt tối đa 5 comment chờ, hủy comment cũ nhất (không mất lượt Page)');
  }
  const live = st.queue.filter(q => q.status === 'pending' || q.status === 'dispatching');
  const terminal = st.queue.filter(q => q.status !== 'pending' && q.status !== 'dispatching')
    .filter(q => (q.sentAt || q.failedAt || q.createdAt || 0) > at - 7 * 24 * 3600e3).slice(-200); // giữ 200 mục đã xử lý (patch Claude đợt 2)
  // Trần 600 chỉ cắt terminal; pending/dispatching không bao giờ bị slice rơi mất lặng lẽ
  const termCap = Math.max(0, 600 - live.length);
  st.queue = [...terminal.slice(-termCap), ...live].sort((x, y) => (x.createdAt || 0) - (y.createdAt || 0));
  st.transcripts = (st.transcripts || []).slice(0, 100)
    .map(t => ({ ...t, text: String(t.text || '').slice(0, 2000) }));
  st.logs = (st.logs || []).slice(0, 200);
}
function ws(s, email) {
  s.data[email] ||= {}; const w = s.data[email];
  w.fb ||= streamDef('facebook'); w.tiktok ||= streamDef('tiktok');
  for (const st of [w.fb, w.tiktok]) {
    const d = streamDef(st.platform);
    for (const k of Object.keys(d)) if (st[k] === undefined) st[k] = d[k];
    // Tương thích state cũ: trần cũ 3/5/20 tự kẹp về 2, giá trị 1 giữ nguyên.
    st.autoCommentsPerChunk = clampCommentLimit(st.autoCommentsPerChunk);
    st.commentsPerTranscript = clampCommentLimit(st.commentsPerTranscript);
    st.geminiModel = validGeminiModel(st.geminiModel);
    st.pendingCancelAfterSec = normalizePendingCancelAfterSec(st.pendingCancelAfterSec);
    if (!['running', 'paused', 'stopped'].includes(st.workerDesiredState))
      st.workerDesiredState = st.runState === 'running' ? 'running' : st.runState === 'paused' ? 'paused' : 'stopped';
    // runState là nguồn sự thật: tool đã tắt thì worker phải tắt theo,
    // kể cả state cũ chưa có workerDesiredState.
    if (st.runState === 'stopped' && st.workerDesiredState !== 'stopped') setWorkerDesired(st, 'stopped');
    if (st.runState === 'running' && st.workerDesiredState === 'stopped') setWorkerDesired(st, 'running');
    for (const q of st.queue || []) {
      if (q.status !== 'pending') continue;
      if (q.pageId && !q.suggestedPageId) { q.suggestedPageId = q.pageId; q.suggestedPageName = q.pageName || ''; }
      q.pageId = null; q.pageName = '';
      if (q.coordination) q.coordination = { ...q.coordination, graphId: '', username: '', targetKey: '' };
      q.expiresAt ||= (q.createdAt || now()) + pendingCancelAfterMs(st);
    }
    st.serviceFocus = normalizeServiceFocus(st.serviceFocus);
    syncServiceFocus(st);
    st.geminiPrompt = normalizeGeminiPrompt(st.geminiPrompt);
    st.savedAt = { live: st.liveSavedAt || 0, pages: 0, bank: st.bankUpdatedAt || 0, settings: 0, worker: 0, ai: 0, rules: 0, service: 0, ...(st.savedAt || {}) };
    if (st.geminiApiKey && !isEncrypted(st.geminiApiKey)) st.geminiApiKey = encryptToken(st.geminiApiKey);
    if (st.geminiApiKey && !st.geminiKeyLast4) st.geminiKeyLast4 = decryptToken(st.geminiApiKey).slice(-4);
    if (!st.geminiApiKey && st.geminiKeyLast4) st.geminiKeyLast4 = '';
    for (const r of st.rules || []) {
      r.toVariants = ruleVariants(r);
      if (r.fromText === 'không' && r.toVariants.join('/') === 'ko') r.toVariants = ['ko', 'k', 'kh'];
      if (r.fromText === 'chị' && r.toVariants.join('/') === 'cj') r.toVariants = ['cj', 'c'];
      r.toText = r.toVariants[0] || '';
    }
    st.bank = (st.bank || []).filter(b => b && b.text).map(b => ({
      id: b.id || id(), text: String(b.text), enabled: b.enabled !== false, used: !!b.used,
      createdAt: b.createdAt || 0, updatedAt: b.updatedAt || b.createdAt || 0, usedAt: b.usedAt || 0,
    }));
    st.liveCoordKey = streamCoordinationKey(st);
    for (const pg of st.pages) {
      if (st.platform === 'tiktok') pg.username = tiktokUsername(pg);
      pg.personaKnowledge ??= 'low'; pg.personaSpelling ??= 'natural';
      pg.personaProfile ??= ''; pg.personaNotes ??= ''; pg.note ??= '';
      const personaStyle = pagePersonaStyle(pg);
      pg.personaVoice ??= personaStyle.id; pg.personaTypingStyle ??= personaStyle.typing;
      pg.sentCount ??= st.queue.filter(q => q.pageId === pg.id && q.status === 'sent').length;
      pg.updatedAt ??= pg.verifiedAt || 0;
      pg.verificationStatus ??= (pg.token ? 'verified' : 'awaiting_token'); pg.tokenError ??= '';
      if (pg.token && !isEncrypted(pg.token)) pg.token = encryptToken(pg.token); // migrate plaintext
    }
    pruneStream(st);
  }
  return w;
}
// Migrate token plaintext + prune revoked/attempts cho mọi tài khoản; trả true nếu có thay đổi cần lưu
function normalizeState(s) {
  s.users ||= {}; s.data ||= {}; s.revokedSessions ||= {}; s.loginAttempts ||= {}; s.adminOtp ||= {}; s.passwordResetOtp ||= {}; s.adminAudit ||= []; s.adminVersions ||= [];
  if (!s.coordination || typeof s.coordination !== 'object') { s.coordination = { leases: {}, transcripts: {}, revision: 0 }; }
  s.coordination.leases ||= {}; s.coordination.transcripts ||= {}; s.coordination.revision ||= 0;
  let changed = pruneCoordination(s);
  for (const adminEmail of adminEmails()) {
    if (s.users[adminEmail] && s.users[adminEmail].role !== 'admin') {
      s.users[adminEmail].role = 'admin'; changed = true;
    }
  }
  for (const email of Object.keys(s.data)) {
    for (const key of ['fb', 'tiktok']) {
      const stream = s.data[email]?.[key];
      if (stream) {
        const auto = clampCommentLimit(stream.autoCommentsPerChunk);
        const perTranscript = clampCommentLimit(stream.commentsPerTranscript);
        if (stream.autoCommentsPerChunk !== auto) { stream.autoCommentsPerChunk = auto; changed = true; }
        if (stream.commentsPerTranscript !== perTranscript) { stream.commentsPerTranscript = perTranscript; changed = true; }
        const coordKey = streamCoordinationKey(stream);
        if (stream.liveCoordKey !== coordKey) { stream.liveCoordKey = coordKey; changed = true; }
        const model = validGeminiModel(stream.geminiModel);
        if (stream.geminiModel !== model) { stream.geminiModel = model; changed = true; }
        if (stream.geminiApiKey && !isEncrypted(stream.geminiApiKey)) { stream.geminiApiKey = encryptToken(stream.geminiApiKey); changed = true; }
        if (stream.geminiApiKey && !stream.geminiKeyLast4) { stream.geminiKeyLast4 = decryptToken(stream.geminiApiKey).slice(-4); changed = true; }
        if (!stream.geminiApiKey && stream.geminiKeyLast4) { stream.geminiKeyLast4 = ''; changed = true; }
      }
      for (const pg of s.data[email]?.[key]?.pages || []) {
        if (key === 'tiktok') {
          const username = tiktokUsername(pg);
          if (pg.username !== username) { pg.username = username; changed = true; }
        }
        if (pg.token && !isEncrypted(pg.token)) { pg.token = encryptToken(pg.token); changed = true; }
        if (pg.token && !pg.tokenLast4) { pg.tokenLast4 = decryptToken(pg.token).slice(-4); changed = true; }
        if (!pg.token && pg.tokenLast4) { pg.tokenLast4 = ''; changed = true; }
      }
    }
  }
  for (const [email, ch] of Object.entries(s.adminOtp)) if (!ch?.exp || ch.exp < now()) delete s.adminOtp[email];
  for (const [email, ch] of Object.entries(s.passwordResetOtp)) if (!ch?.exp || ch.exp < now()) delete s.passwordResetOtp[email];
  for (const [jti, exp] of Object.entries(s.revokedSessions)) if (exp < now()) { delete s.revokedSessions[jti]; changed = true; }
  for (const [k, v] of Object.entries(s.loginAttempts)) if ((v.lockedUntil || 0) < now() && (v.windowStart || 0) < now() - 3600e3) { delete s.loginAttempts[k]; changed = true; }
  const attKeys = Object.keys(s.loginAttempts);
  if (attKeys.length > 500) { // chặn phình state do nhiều email/IP giả
    attKeys.filter(k => !(s.loginAttempts[k].lockedUntil > now()))
      .sort((a, b) => (s.loginAttempts[a].windowStart || 0) - (s.loginAttempts[b].windowStart || 0))
      .slice(0, Math.max(0, attKeys.length - 500)).forEach(k => delete s.loginAttempts[k]);
    changed = true;
  }
  return changed;
}
function geminiKeyInfo(st) {
  const stored = decryptToken(st?.geminiApiKey || '');
  const envKey = String(process.env.GEMINI_API_KEY || '').trim();
  const key = stored || envKey;
  return {
    key,
    configured: !!key,
    source: stored ? 'tool' : envKey ? 'env' : '',
    last4: stored ? (st.geminiKeyLast4 || stored.slice(-4)) : envKey ? envKey.slice(-4) : '',
    model: validGeminiModel(st?.geminiModel),
  };
}
function pubStream(st, coordOpts = null) {
  const ai = geminiKeyInfo(st);
  const ctx = coordOpts ? coordinationContext(st, coordOpts) : null;
  const tNow = now();
  const workerLastSeenAt = Number(st.workerLastSeenAt || 0);
  const workerHeartbeatAgeSec = workerLastSeenAt ? Math.max(0, Math.round((tNow - workerLastSeenAt) / 1000)) : null;
  const workerAlive = !!(workerLastSeenAt && (tNow - workerLastSeenAt) < 90e3);
  const workerStale180 = st.runState === 'running' && (!workerLastSeenAt || (tNow - workerLastSeenAt) > 180e3);
  const lastTranscriptAt = Number(st.transcripts?.[0]?.at || 0);
  return {
    ...st,
    coordination: ctx ? coordinationStatus(ctx) : null,
    health: {
      workerAlive,
      workerLastSeenAt,
      workerHeartbeatAgeSec,
      workerStale180,
      workerDesiredState: st.workerDesiredState || (st.runState === 'running' ? 'running' : st.runState),
      workerStopRequestedAt: st.workerStopRequestedAt || 0,
      workerShouldStop: workerShouldStop(st),
      workerStoppedByTool: workerShouldStop(st),
      workerStatus: st.workerStatus || '',
      lastTranscriptAt,
      lastDispatchError: st.lastDispatchError || null,
      liveObjectVerifyStatus: st.liveObjectVerifyStatus || 'unverified',
      liveObjectVerifyError: st.liveObjectVerifyError || '',
      liveObjectVerifyReason: st.liveObjectVerifyReason || '',
      liveObjectVerifyAt: st.liveObjectVerifyAt || 0,
      liveObjectVerifyTrace: Array.isArray(st.liveObjectVerifyTrace) ? st.liveObjectVerifyTrace : [],
    },
    // Không bao giờ trả Gemini key rõ/mã hoá ra UI/API.
    geminiApiKey: undefined,
    geminiConfigured: ai.configured,
    geminiKeySource: ai.source,
    geminiKeyLast4: ai.last4,
    geminiModel: ai.model,
    geminiPrompt: normalizeGeminiPrompt(st.geminiPrompt),
    geminiPromptDefault: DEFAULT_GEMINI_PROMPT,
    // tokenLast4 cache sẵn lúc nạp token: 80 Page không phải giải mã 80 token mỗi response/poll
    pages: st.pages.map(p => ({ ...p, token: undefined, tokenLast4: p.tokenLast4 || '', hasToken: !!p.token })),
  };
}
function log(st, level, message) {
  st.logs.unshift({ id: id(), at: now(), level, message: String(message).slice(0, 500) });
  st.logs = st.logs.slice(0, 200);
}

/* ---------- điều phối nhiều tài khoản cùng live Facebook/TikTok ----------
   Hai tài khoản có pool Page/tài khoản TikTok giống nhau vẫn tách
   queue/settings, nhưng khi cùng một live thì dùng chung một bản ghi
   coordination (app_meta trên Postgres / top-level JSON trên Blob). Mọi lần
   sinh/claim đều chạm bản ghi này nên hai instance ghi đồng thời chỉ một
   thắng transaction; lượt thua nhận STATE_CONFLICT và worker/action
   replay-safe tự chạy lại trên state mới, thấy lease/nội dung/rate của tài
   khoản kia thay vì gửi trùng. */
function ensureCoordination(s) {
  if (!s.coordination || typeof s.coordination !== 'object') s.coordination = { leases: {}, transcripts: {}, revision: 0 };
  s.coordination.leases ||= {}; s.coordination.transcripts ||= {}; s.coordination.revision ||= 0;
  return s.coordination;
}
function pruneCoordination(s, at = now()) {
  const c = ensureCoordination(s);
  let changed = false;
  for (const [key, lease] of Object.entries(c.leases)) {
    if (!lease || !(lease.expiresAt > at)) { delete c.leases[key]; changed = true; }
  }
  for (const [key, entry] of Object.entries(c.transcripts)) {
    if (!entry?.owners) { delete c.transcripts[key]; changed = true; continue; }
    for (const [owner, expiresAt] of Object.entries(entry.owners)) {
      if (!(expiresAt > at)) { delete entry.owners[owner]; changed = true; }
    }
    if (!Object.keys(entry.owners).length) { delete c.transcripts[key]; changed = true; }
  }
  const leaseKeys = Object.keys(c.leases);
  if (leaseKeys.length > 500) {
    leaseKeys.sort((a, b) => (c.leases[a].expiresAt || 0) - (c.leases[b].expiresAt || 0))
      .slice(0, leaseKeys.length - 500).forEach(k => delete c.leases[k]);
    changed = true;
  }
  const trKeys = Object.keys(c.transcripts);
  if (trKeys.length > 300) {
    trKeys.sort((a, b) => (c.transcripts[a].updatedAt || 0) - (c.transcripts[b].updatedAt || 0))
      .slice(0, trKeys.length - 300).forEach(k => delete c.transcripts[k]);
    changed = true;
  }
  return changed;
}
const coordOwnerId = email => crypto.createHash('sha256')
  .update(String(email || '').toLowerCase() + '|' + authSecret()).digest('hex').slice(0, 16);
function coordOwnerLabel(email) {
  const emails = Object.keys(ACCOUNTS).sort();
  const idx = emails.indexOf(String(email || '').toLowerCase());
  return idx >= 0 ? `Tài khoản ${String.fromCharCode(65 + idx)}` : 'Tài khoản khác';
}
const cleanTikTokHandle = value => {
  const handle = decodeURIComponent(String(value || '')).trim().replace(/^@+/, '').toLowerCase();
  return /^[a-z0-9._-]{2,64}$/.test(handle) ? handle : '';
};
function tiktokUsername(page) {
  // Ưu tiên @handle trong URL profile vì tên hiển thị có thể khác nhau giữa
  // hai tài khoản tool; sau đó mới tới username đã lưu/tên nhập dạng @handle.
  for (const value of [page?.url, page?.username, page?.name]) {
    const raw = String(value || '').trim();
    if (!raw) continue;
    try {
      const url = new URL(/^https?:\/\//i.test(raw) ? raw : 'https://' + raw);
      if (/(^|\.)tiktok\.com$/i.test(url.hostname)) {
        const handle = cleanTikTokHandle(url.pathname.split('/').find(x => x.startsWith('@')));
        if (handle) return handle;
      }
    } catch { /* không phải URL, xét dạng @handle/tên bên dưới */ }
    const handle = cleanTikTokHandle(raw);
    if (handle && (raw.startsWith('@') || value === page?.username || /^[a-z0-9._-]+$/i.test(raw))) return handle;
  }
  return '';
}
function parseTikTokLiveKey(input, manualRoomId = '') {
  const manual = String(manualRoomId || '').trim();
  if (/^\d{5,}$/.test(manual)) return `tiktok:room:${manual}`;
  const raw = String(input || '').trim();
  if (!raw) return '';
  let url;
  try { url = new URL(/^https?:\/\//i.test(raw) ? raw : 'https://' + raw); } catch { return ''; }
  const host = url.hostname.toLowerCase().replace(/^(www\.|m\.)/, '');
  if (!/(^|\.)tiktok\.com$/.test(host)) return '';
  const parts = url.pathname.split('/').filter(Boolean).map(x => {
    try { return decodeURIComponent(x); } catch { return x; }
  });
  // Room/live ID là định danh chắc nhất khi URL mang theo; bỏ mọi query còn lại.
  for (const key of ['room_id', 'roomId', 'live_id', 'liveId', 'roomID', 'liveID']) {
    const value = String(url.searchParams.get(key) || '').trim();
    if (/^\d{5,}$/.test(value)) return `tiktok:room:${value}`;
  }
  const roomPath = parts.findIndex(x => ['room', 'live-room'].includes(x.toLowerCase()));
  if (roomPath >= 0 && /^\d{5,}$/.test(parts[roomPath + 1] || ''))
    return `tiktok:room:${parts[roomPath + 1]}`;
  // Link rút gọn: cùng mã share dù query khác nhau là cùng live. Hai mã share
  // khác nhau trỏ cùng live thì không thể biết chắc nếu không resolve mạng,
  // nên giữ hai khóa riêng thay vì khóa nhầm hai live khác nhau.
  if (['vt.tiktok.com', 'vm.tiktok.com'].includes(host) && parts[0])
    return `tiktok:share:${host}:${parts[0]}`;
  if (parts[0]?.toLowerCase() === 't' && parts[1])
    return `tiktok:share:tiktok.com/t:${parts[1]}`;
  // Dạng chuẩn /@host/live: query/share params không đổi khóa. Đây là khóa
  // theo phòng live của host; lease/content window ngắn nên không khóa dài hạn.
  const hostHandle = cleanTikTokHandle(parts.find(x => x.startsWith('@')));
  const liveAt = parts.findIndex(x => x.toLowerCase() === 'live');
  if (hostHandle && liveAt > 0) {
    const maybeRoom = parts.slice(liveAt + 1).find(x => /^\d{5,}$/.test(x));
    return maybeRoom ? `tiktok:room:${maybeRoom}` : `tiktok:host:@${hostHandle}`;
  }
  return '';
}
function streamCoordinationKey(st) {
  if (st?.platform === 'facebook')
    return /^\d{5,}$/.test(String(st.liveObjectId || '')) ? `facebook:${st.liveObjectId}` : '';
  if (st?.platform === 'tiktok')
    return parseTikTokLiveKey(st.liveUrl, st.liveObjectId) || String(st.liveCoordKey || '');
  return '';
}
function coordinationContext(st, opts = {}) {
  const state = opts.coordination?.state || opts.state;
  const email = String(opts.coordination?.email || opts.email || '').toLowerCase();
  const liveKey = streamCoordinationKey(st);
  if (!state || !email || !liveKey) return null;
  ensureCoordination(state); pruneCoordination(state);
  return { state, email, ownerId: coordOwnerId(email), ownerLabel: coordOwnerLabel(email),
    platform: st.platform, streamKey: st.platform === 'tiktok' ? 'tiktok' : 'fb',
    liveKey, liveId: st.platform === 'facebook' ? String(st.liveObjectId) : liveKey, stream: st };
}
const coordOpts = (s, email) => ({ coordination: { state: s, email } });
function coordinationParticipants(ctx) {
  const out = [];
  for (const [email, workspace] of Object.entries(ctx.state.data || {})) {
    const stream = workspace?.[ctx.streamKey];
    if (stream?.platform === ctx.platform && streamCoordinationKey(stream) === ctx.liveKey)
      out.push({ email, ownerId: coordOwnerId(email), ownerLabel: coordOwnerLabel(email), stream });
  }
  if (!out.some(x => x.email === ctx.email)) out.push({ email: ctx.email, ownerId: ctx.ownerId, ownerLabel: ctx.ownerLabel, stream: ctx.stream });
  return out;
}
function coordinationLimits(ctx) {
  const participants = coordinationParticipants(ctx);
  const active = participants.filter(x => x.email === ctx.email || x.stream.runState === 'running');
  const pool = active.length ? active : participants;
  return {
    participants,
    spacingSec: Math.max(5, ...pool.map(x => Number(x.stream.spacingMin) || 45)),
    hourlyLimit: Math.max(1, ...pool.map(x => Number(x.stream.hourlyLimit) || 30)),
  };
}
const pageCoordKey = (page, platform = 'facebook') => {
  if (platform === 'tiktok') {
    const username = tiktokUsername(page);
    if (username) return 'username:' + username;
    // Chưa có @handle/URL profile: tên nhập giống nhau vẫn nhận diện cùng
    // profile worker; tên hiển thị khác nhau thì không đoán là cùng tài khoản.
    return page?.name ? 'name:' + textKey(page.name) : '';
  }
  return String(page?.graphId || '').trim()
    || (page?.name ? 'name:' + textKey(page.name) : '');
};
const leaseKey = (liveKey, targetKey) => `${liveKey}|${targetKey}`;
function activeLease(ctx, targetKey, at = now()) {
  if (!targetKey) return null;
  const leases = ensureCoordination(ctx.state).leases;
  const lease = leases[leaseKey(ctx.liveKey, targetKey)]
    || (ctx.platform === 'facebook' ? leases[leaseKey(ctx.liveId, targetKey)] : null);
  return lease && lease.expiresAt > at ? lease : null;
}
function touchCoordination(ctx) {
  const c = ensureCoordination(ctx.state);
  c.revision = (c.revision || 0) + 1;
  c.updatedAt = now();
}
function reserveCoordinationPage(ctx, page, { itemId = '', expiresAt = now() + COORD_PAGE_LEASE_MS } = {}) {
  const targetKey = pageCoordKey(page, ctx.platform);
  if (!targetKey) return false;
  const existing = activeLease(ctx, targetKey);
  if (existing && existing.ownerId !== ctx.ownerId) return false;
  ensureCoordination(ctx.state).leases[leaseKey(ctx.liveKey, targetKey)] = {
    platform: ctx.platform, liveKey: ctx.liveKey, liveId: ctx.liveId,
    graphId: String(page.graphId || ''), username: ctx.platform === 'tiktok' ? tiktokUsername(page) : '',
    pageKey: targetKey, targetKey,
    pageName: page.name || '', ownerId: ctx.ownerId, ownerLabel: ctx.ownerLabel,
    queueItemId: itemId || existing?.queueItemId || '', updatedAt: now(), expiresAt,
  };
  touchCoordination(ctx);
  return true;
}
function releaseCoordinationLease(ctx, pageOrKey) {
  const targetKey = typeof pageOrKey === 'string' ? pageOrKey : pageCoordKey(pageOrKey, ctx.platform);
  const leases = ensureCoordination(ctx.state).leases;
  let released = false;
  for (const key of [leaseKey(ctx.liveKey, targetKey), leaseKey(ctx.liveId, targetKey)]) {
    if (leases[key]?.ownerId === ctx.ownerId) { delete leases[key]; released = true; }
  }
  if (released) touchCoordination(ctx);
  return released;
}
function releaseCoordinationForAccount(state, email, liveKey = '', platform = '') {
  if (!state || !email) return 0;
  const ownerId = coordOwnerId(email);
  const c = ensureCoordination(state);
  let released = 0;
  for (const [key, lease] of Object.entries(c.leases)) {
    const sameLive = !liveKey || String(lease.liveKey || lease.liveId || '') === String(liveKey)
      || String(lease.liveId || '') === String(liveKey);
    const samePlatform = !platform || !lease.platform || lease.platform === platform;
    if (lease.ownerId === ownerId && sameLive && samePlatform) {
      delete c.leases[key]; released++;
    }
  }
  if (released) { c.revision = (c.revision || 0) + 1; c.updatedAt = now(); }
  return released;
}
function clearSessionFlow(state, email, st, { liveKeys = [] } = {}) {
  // Phiên live mới mặc định sạch luồng cũ: transcript/log/hàng đợi mọi trạng thái,
  // bộ đếm đã gửi/QC/Page đang giữ đều về 0. Chỉ giữ Page/token/kho/cấu hình/tỉ lệ.
  const cleared = {
    queue: (st.queue || []).length,
    pending: (st.queue || []).filter(q => q.status === 'pending' || q.status === 'dispatching').length,
    sent: (st.queue || []).filter(q => q.status === 'sent' || q.status === 'dry_run').length,
    transcripts: (st.transcripts || []).length,
    logs: (st.logs || []).length,
  };
  st.queue = [];
  st.transcripts = [];
  st.logs = [];
  st.recentChunkIds = [];
  st.hostCount = 0;
  st.bankCount = 0;
  st.lastPageIdx = -1;
  st.lastScheduledAt = 0;
  st.lastDispatchError = null;
  for (const page of st.pages || []) {
    page.sentCount = 0;
    page.lastUsedAt = 0;
    page.lastAssignedAt = 0;
  }
  if (state && email) {
    releaseCoordinationForAccount(state, email, '', st.platform);
    const ownerId = coordOwnerId(email);
    const c = ensureCoordination(state);
    let touched = false;
    for (const [key, entry] of Object.entries(c.transcripts || {})) {
      if (!entry?.owners?.[ownerId]) continue;
      delete entry.owners[ownerId];
      touched = true;
      if (!Object.keys(entry.owners).length) delete c.transcripts[key];
    }
    if (touched) { c.revision = (c.revision || 0) + 1; c.updatedAt = now(); }
  }
  st.resetAt = now();
  st.sessionStartedAt = st.resetAt;
  return { ...cleared, resetAt: st.resetAt };
}
function textSimilarity(a, b) {
  const A = new Set(textKey(a).split(' ').filter(Boolean));
  const B = new Set(textKey(b).split(' ').filter(Boolean));
  if (Math.min(A.size, B.size) < 6) return textKey(a) === textKey(b) ? 1 : 0;
  const hit = [...A].filter(x => B.has(x)).length;
  return hit / new Set([...A, ...B]).size;
}
const COMMENT_FILLER = new Set(['e', 'em', 'chi', 'cj', 'c', 'anh', 'a', 'da', 'oi', 'nha', 'nhe', 'a2']);
const INTENT_TOKEN_CACHE = new Map();
function commentIntentTokens(text) {
  const raw = String(text || '');
  const cached = INTENT_TOKEN_CACHE.get(raw);
  if (cached) return [...cached];
  const tokens = textKey(text).split(' ').filter(Boolean)
    .filter(w => !COMMENT_FILLER.has(w));
  // "can inbox..." và "co can inbox..." là cùng một ý; bỏ modal mở đầu
  // không làm mất thực thể/aspect phía sau.
  while (tokens.length > 2 && ['co', 'can', 'muon', 'dinh'].includes(tokens[0])) tokens.shift();
  if (INTENT_TOKEN_CACHE.size >= 5000) INTENT_TOKEN_CACHE.clear();
  INTENT_TOKEN_CACHE.set(raw, [...tokens]);
  return tokens;
}
function commentSimilarity(a, b) {
  const A = new Set(commentIntentTokens(a));
  const B = new Set(commentIntentTokens(b));
  if (!A.size || !B.size) return 0;
  const hit = [...A].filter(x => B.has(x)).length;
  return Math.max(hit / Math.min(A.size, B.size),
    hit / new Set([...A, ...B]).size);
}
function isNearDuplicateText(a, b) {
  if (textKey(a) === textKey(b)) return true;
  const A = new Set(commentIntentTokens(a));
  const B = new Set(commentIntentTokens(b));
  if (!A.size || !B.size) return false;
  if ([...A].sort().join(' ') === [...B].sort().join(' ')) return true;
  const hit = [...A].filter(x => B.has(x)).length;
  const containment = hit / Math.min(A.size, B.size);
  const jaccard = hit / new Set([...A, ...B]).size;
  if (Math.min(A.size, B.size) >= 3
    && ((containment >= 0.9 && Math.abs(A.size - B.size) <= 1) || jaccard >= 0.8)) return true;
  return isNearDuplicateStructure(a, b);
}
const ASPECT_CACHE = new Map();
function commentAspect(text) {
  const raw = String(text || '');
  if (ASPECT_CACHE.has(raw)) return ASPECT_CACHE.get(raw);
  const key = textKey(text);
  const aspects = [
    ['host-beauty', /\bda dep nhu (?:host|chi|em|cj|c)\b|\bdep nhu host\b/],
    ['review', /\b(?:review|nguoi tung lam|khach cu|hinh that|anh that|feedback|xin hinh|hinh khach)\b/],
    // Giá rõ ràng thắng mở đầu trải nghiệm/đau trá hình ("sợ sưng, giá sao")
    ['price', /\b(?:gia|uu dai|giam|khuyen mai|voucher|tra gop|chi phi|bao nhieu tien|nhieu tien)\b/],
    ['experience', /\b(?:trc|truoc|moi lam|lam may hom|dang bong|da lam|lam roi|tung lam|lam thu|trai nghiem|cam nhan|sua duoc|sua dc|form la me|nhin thay form)\b/],
    ['location', /\b(?:chi nhanh|dia chi|o dau|co so|gan nha|o tinh|tinh xa|len lam|di lai|lam o dau|cho nao lam|quan may)\b/],
    ['booking', /\b(?:dat lich|lich|hen|giu deal|giu gia|deal giu|con suat|dang ky|giu cho|giu suat|chot lich)\b/],
    ['aftercare', /\b(?:kieng|cham soc sau|sau lam|nghi duong|makeup|rua mat|chong nang|ve nha|sau khi lam|cham soc)\b/],
    ['process', /\b(?:quy trinh|cac buoc|buoc nao|thu tuc|chuan bi|truoc khi|can lam gi truoc|an uong|ngung|tam ngung|test truoc|tham kham|tu van truoc|kiem tra truoc|bat dau sao|dung sao|lam sao cho dung|the nao cho dung)\b/],
    ['duration', /\b(?:bao lau|may buoi|may ngay|may tuan|may thang|bong|len mau|thay ket qua|lam lai|bao nhieu (?:buoi|ngay|tuan|thang|lan))\b/],
    ['pain', /\b(?:dau|buot|rat|xot|sung|bam|tham kim|cham chich)\b/],
    ['warranty', /\b(?:bao hanh|dam lai|dam|doi tra|phi dam)\b/],
    ['eligibility', /\b(?:lam duoc khong|dung duoc khong|hop da|hop voi|truong hop|da nao|tuoi nao|ap dung duoc)\b/],
    ['comparison', /\b(?:khac nhau|khac gi|so sanh|nen chon|phan van)\b/],
    // Giá xét cuối: "kiêng gì nhiều", "sinh viên sợ mỏng da", "combo hợp da nào"
    // không phải hỏi giá. Chỉ tính khi thật sự hỏi tiền/ưu đãi/giảm.
    ['price', /\b(?:gia|bao nhieu tien|nhieu tien|uu dai|giam|khuyen mai|voucher|tra gop|chi phi|mat phi|deal|combo (?:nay |do )?(?:nhieu|bao nhieu|gia|tinh sao)|tinh gia|con giam|gia nay|gia do|het bao nhieu|ton bao nhieu|coc truoc|can coc)\b|\bbao nhieu\b(?!\s+(?:buoi|ngay|tuan|thang|lan|suat|tuoi))/],
  ];
  const out = aspects.find(([, re]) => re.test(key))?.[0] || 'service';
  if (ASPECT_CACHE.size >= 5000) ASPECT_CACHE.clear();
  ASPECT_CACHE.set(raw, out);
  return out;
}
/* ---------- đa dạng ý định comment (28/12/2026: chị bắt lỗi toàn hỏi giá) ----------
   Trần cứng trên cửa sổ 5 comment liên tiếp (4 gần nhất + comment mới):
   hỏi giá tối đa 1/5, ý khác tối đa 2/5, và không lặp cùng ý định liên tiếp.
   Áp ở mọi nguồn: kho, Gemini (validate/repair), fallback-host và cổng QC cuối.
   recentComments theo thứ tự cũ -> mới. */
const INTENT_LABELS = {
  price: 'hỏi giá/ưu đãi', service: 'hỏi dịch vụ', experience: 'trải nghiệm',
  duration: 'thời gian/liệu trình', location: 'địa điểm/chi nhánh',
  aftercare: 'chăm sóc sau làm', booking: 'đặt lịch', process: 'quy trình/chuẩn bị',
  pain: 'đau/sưng', eligibility: 'hợp trường hợp nào', review: 'xin review/hình thật',
  warranty: 'bảo hành/dặm lại', comparison: 'so sánh/phân vân', 'host-beauty': 'da đẹp như host',
};
const INTENT_ROTATION = ['service', 'experience', 'duration', 'location', 'aftercare', 'booking', 'process'];
function intentGateError(text, recentComments = []) {
  const intent = commentAspect(text);
  const recent = (recentComments || []).filter(Boolean).slice(-4);
  const recentIntents = recent.map(old => commentAspect(old));
  if (recentIntents.length && recentIntents[recentIntents.length - 1] === intent)
    return `lặp ý định liên tiếp (${INTENT_LABELS[intent] || intent}), phải đổi sang ý khác như dịch vụ/trải nghiệm/thời gian/địa điểm/chăm sóc sau làm/đặt lịch/quy trình`;
  const same = recentIntents.filter(x => x === intent).length;
  if (intent === 'price' && same >= 1)
    return 'hỏi giá vượt trần 1/5 comment gần nhất, phải đổi sang ý khác như dịch vụ/trải nghiệm/thời gian/địa điểm/chăm sóc sau làm/đặt lịch/quy trình';
  if (intent !== 'price' && same >= 2)
    return `ý ${INTENT_LABELS[intent] || intent} đã chiếm ${same}/4 comment gần nhất (trần 2/5), phải đổi ý khác`;
  return '';
}
function suggestedIntents(recentComments = []) {
  const recentIntents = (recentComments || []).filter(Boolean).slice(-8).map(old => commentAspect(old));
  const last = recentIntents[recentIntents.length - 1];
  const priceFull = recentIntents.slice(-4).includes('price');
  return INTENT_ROTATION
    .filter(x => x !== last)
    .sort((a, b) => recentIntents.filter(x => x === a).length - recentIntents.filter(x => x === b).length)
    .slice(0, 4)
    .map(x => INTENT_LABELS[x])
    .concat(priceFull ? [] : [])
    .join(', ');
}
const STRUCTURE_CACHE = new Map();
function commentStructureKey(text) {
  const raw = String(text || '');
  if (STRUCTURE_CACHE.has(raw)) return STRUCTURE_CACHE.get(raw);
  const aspect = commentAspect(text);
  let tokens = commentIntentTokens(text).map(w => {
    if (['chi', 'em', 'anh', 'minh', 'shop', 'ban'].includes(w)) return 'PRON';
    if (/^\d+$/.test(w)) return 'NUM';
    if (['rejuran', 'healer', 'restylen', 'fuller', 'ludo', 'peel', 'laser', 'filler', 'botox', 'meso'].includes(w)) return 'ENTITY';
    if (['may', 'moi', 'da', 'toc', 'rang', 'combo'].includes(w)) return 'SERVICE';
    return w;
  });
  const opening = tokens.slice(0, 3).join(' ');
  const ending = /\bla sao\b/.test(textKey(text)) ? 'la-sao'
    : /\bbao nhieu\b/.test(textKey(text)) ? 'bao-nhieu'
      : /\bkhong\b/.test(textKey(text)) ? 'khong' : 'statement';
  const out = `${aspect}|${opening}|${ending}|${tokens.join(' ')}`;
  if (STRUCTURE_CACHE.size >= 5000) STRUCTURE_CACHE.clear();
  STRUCTURE_CACHE.set(raw, out);
  return out;
}
function isNearDuplicateStructure(a, b) {
  const aspectA = commentAspect(a), aspectB = commentAspect(b);
  const keyA = textKey(a), keyB = textKey(b);
  const tokensA = commentIntentTokens(a), tokensB = commentIntentTokens(b);
  const openingA = tokensA.slice(0, 2).join(' '), openingB = tokensB.slice(0, 2).join(' ');
  const sim = commentSimilarity(a, b);
  if (/\bla sao\b/.test(keyA) && /\bla sao\b/.test(keyB) && aspectA === aspectB) return true;
  if (aspectA === aspectB && aspectA !== 'service' && openingA && openingA === openingB && sim >= 0.42) return true;
  const skeletonA = commentStructureKey(a).split('|').slice(3).join('|').split(' ');
  const skeletonB = commentStructureKey(b).split('|').slice(3).join('|').split(' ');
  const setA = new Set(skeletonA), setB = new Set(skeletonB);
  const hit = [...setA].filter(x => setB.has(x)).length;
  const skeletonSim = hit / Math.max(1, new Set([...setA, ...setB]).size);
  const sameOpening = tokensA[0] && tokensA[0] === tokensB[0];
  return aspectA === aspectB && skeletonSim >= (sameOpening ? 0.72 : 0.86);
}
/* ---------- học cấu trúc comment từ kho (28/12/2026) ----------
   Phân tích kho theo ý định, cấu trúc câu, mở đầu, độ dài, teencode, xưng hô;
   dùng làm mẫu cấu trúc cho comment theo host, xoay vòng không lặp cấu
   trúc/ý định gần nhau. Cache theo bankUpdatedAt + số câu. */
const BANK_PROFILE_CACHE = new Map();
function structureSkeleton(text) {
  const key = commentStructureKey(text).split('|');
  return { intent: key[0], opening: key[1], ending: key[2], skeleton: key.slice(3).join('|') };
}
function bankStructureProfile(bank = []) {
  const items = (bank || []).filter(b => b && b.text);
  const cacheKey = `${items.length}|${items.reduce((a, b) => a + (b.updatedAt || b.createdAt || 0), 0)}`;
  if (BANK_PROFILE_CACHE.has(cacheKey)) return BANK_PROFILE_CACHE.get(cacheKey);
  const byIntent = {}, openings = {}, endings = {}, pronouns = {};
  let words = 0, teencode = 0;
  const examples = [];
  for (const b of items) {
    const text = canonicalizeServiceTerms(String(b.text).trim());
    const sk = structureSkeleton(text);
    byIntent[sk.intent] = (byIntent[sk.intent] || 0) + 1;
    openings[sk.opening] = (openings[sk.opening] || 0) + 1;
    endings[sk.ending] = (endings[sk.ending] || 0) + 1;
    const toks = textKey(text).split(/\s+/).filter(Boolean);
    words += toks.length;
    teencode += typeof teencodeDensity === 'function' ? teencodeDensity(text).abbreviationCount : 0;
    for (const p of ['e', 'em', 'c', 'cj', 'chi', 'a', 'anh', 'mk', 'minh', 'b', 'shop'])
      if (toks.includes(p)) pronouns[p] = (pronouns[p] || 0) + 1;
    examples.push({ text, ...sk, words: toks.length });
  }
  const n = items.length || 1;
  const profile = {
    total: items.length, byIntent,
    priceRatio: Math.round(1000 * (byIntent.price || 0) / n) / 10,
    avgWords: Math.round(10 * words / n) / 10,
    avgTeencode: Math.round(100 * teencode / n) / 100,
    topOpenings: Object.entries(openings).sort((a, b) => b[1] - a[1]).slice(0, 8),
    endings, pronouns, examples,
  };
  if (BANK_PROFILE_CACHE.size >= 8) BANK_PROFILE_CACHE.clear();
  BANK_PROFILE_CACHE.set(cacheKey, profile);
  return profile;
}
function pickBankStructureExamples(bank = [], recentComments = [], limit = 6) {
  const profile = bankStructureProfile(bank);
  if (!profile.examples.length) return { profile, examples: [] };
  const recent = (recentComments || []).filter(Boolean).slice(-8);
  const recentIntents = recent.map(old => commentAspect(old));
  const recentOpenings = new Set(recent.map(old => structureSkeleton(old).opening));
  const recentSkeletons = new Set(recent.map(old => structureSkeleton(old).skeleton));
  const priceFull = recentIntents.slice(-4).includes('price');
  const scored = profile.examples
    .filter(ex => !(priceFull && ex.intent === 'price'))
    .map(ex => ({
      ex,
      score: recentIntents.filter(x => x === ex.intent).length * 3
        + (recentOpenings.has(ex.opening) ? 4 : 0)
        + (recentSkeletons.has(ex.skeleton) ? 10 : 0)
        + (ex.intent === 'price' ? 2 : 0),
    }))
    .sort((a, b) => a.score - b.score);
  const out = [], usedIntent = new Set(), usedOpening = new Set();
  for (const { ex } of scored) {
    if (out.length >= limit) break;
    if (usedOpening.has(ex.opening)) continue;
    if (usedIntent.has(ex.intent) && out.length < limit - 1) continue;
    out.push(ex); usedIntent.add(ex.intent); usedOpening.add(ex.opening);
  }
  for (const { ex } of scored) {
    if (out.length >= limit) break;
    if (!out.includes(ex)) out.push(ex);
  }
  return { profile, examples: out };
}
function isEmptyPraiseOrSarcasm(text) {
  const key = textKey(text);
  if (/\bda dep nhu\b.*\b(?:sao|lam sao|cach nao)\b/.test(key)) return false;
  return /\b(?:dep qua|xinh qua|dinh qua|qua dep|qua xinh|host dep|chi dep|em dep|noi hay qua|that khong vay|co that khong|nghe ao|ao qua)\b/.test(key);
}
function coordinationQueue(ctx) {
  return coordinationParticipants(ctx).flatMap(participant =>
    (participant.stream.queue || []).map(item => ({ ...item, _ownerId: participant.ownerId,
      _ownerLabel: participant.ownerLabel, _stream: participant.stream })));
}
function coordinationRecentTexts(ctx, at = now()) {
  return coordinationQueue(ctx)
    .filter(q => q.status === 'pending' || q.status === 'dispatching'
      || ((q.sentAt || q.failedAt || q.createdAt || 0) > at - COORD_CONTENT_WINDOW_MS
        && ['sent', 'dry_run', 'needs_review'].includes(q.status)))
    .slice(-480).map(q => q.text).filter(Boolean);
}
/* ---------- chống lặp Page + trùng ý (29/12/2026: Hương Lan 2 comment liền) ----------
   Áp ở MỌI nguồn (kho/host/Gemini/fallback) lúc sinh và kiểm tra lại ngay
   trước dispatch/claim, vì hàng đợi có thể đổi thứ tự/Page sau khi sinh:
   - Không cùng Page gửi 2 comment liên tiếp nếu còn Page khả dụng khác;
     chọn Page giãn vòng theo lịch sử gửi/chờ gần nhất, không chỉ LRU gán.
   - Trùng/gần trùng câu xét cửa sổ 40 comment; cùng ý định + gần giống
     xét cửa sổ 12 comment gần nhất. */
const RECENT_DUPLICATE_WINDOW = 40;
const RECENT_IDEA_WINDOW = 12;
const SERVICE_IDENTITY_TOKENS = new Set(['may', 'moi', 'da', 'toc', 'rang', 'combo',
  'phun', 'xam', 'filler', 'botox', 'meso', 'peel', 'laser', 'rejuran', 'healer',
  'mun', 'nam', 'nang', 'cang', 'bong', 'tham', 'seo', 'nach', 'bikini']);
function isRecentDuplicateText(text, recentTexts = []) {
  const recent = (recentTexts || []).filter(Boolean).slice(-RECENT_DUPLICATE_WINDOW);
  if (recent.some(old => isNearDuplicateText(text, old))) return true;
  const aspect = commentAspect(text);
  if (aspect === 'service') return false;
  const tokens = new Set(commentIntentTokens(text));
  return recent.slice(-RECENT_IDEA_WINDOW).some(old => {
    if (commentAspect(old) !== aspect) return false;
    const oldTokens = new Set(commentIntentTokens(old));
    const sharedService = [...tokens].some(w => SERVICE_IDENTITY_TOKENS.has(w) && oldTokens.has(w));
    const sim = commentSimilarity(text, old);
    return sim >= 0.5 || (sharedService && sim >= 0.34);
  });
}
function recentDuplicateError(text, recentTexts = []) {
  const recent = (recentTexts || []).filter(Boolean);
  if (isRecentDuplicateText(text, recent))
    return 'trùng/gần trùng ý hoặc câu với comment gần đây';
  return intentGateError(text, recent);
}
function pageIdentityKeys(page, platform = 'facebook') {
  const keys = new Set();
  if (!page) return keys;
  const coordKey = pageCoordKey(page, platform);
  if (coordKey) keys.add(coordKey);
  if (page.id) keys.add('id:' + page.id);
  if (page.graphId) keys.add(String(page.graphId));
  const username = platform === 'tiktok' ? tiktokUsername(page) : '';
  if (username) keys.add('username:' + username);
  if (page.name) keys.add('name:' + textKey(page.name));
  return keys;
}
function itemIdentityKeys(st, item) {
  const keys = new Set();
  if (!item) return keys;
  const platform = item.coordination?.platform || st?.platform || 'facebook';
  if (item.coordination?.targetKey) keys.add(item.coordination.targetKey);
  if (item.coordination?.graphId) keys.add(String(item.coordination.graphId));
  if (item.coordination?.username) keys.add('username:' + item.coordination.username);
  if (item.pageId) keys.add('id:' + item.pageId);
  if (item.pageName) keys.add('name:' + textKey(item.pageName));
  if (item.status === 'pending' && item.suggestedPageId) keys.add('id:' + item.suggestedPageId);
  if (item.status === 'pending' && item.suggestedPageName) keys.add('name:' + textKey(item.suggestedPageName));
  const stream = item._stream || st;
  const mapped = (stream?.pages || []).find(p => p.id === (item.pageId || (item.status === 'pending' ? item.suggestedPageId : null)));
  for (const key of pageIdentityKeys(mapped, platform)) keys.add(key);
  return keys;
}
const identityOverlap = (a, b) => [...a].some(key => b.has(key));
function queueSequenceItems(st, ctx = null, { excludeId = '' } = {}) {
  const items = (ctx ? coordinationQueue(ctx) : (st.queue || []))
    .filter(q => q.id !== excludeId && q.text
      && ['pending', 'dispatching', 'sent', 'dry_run', 'needs_review'].includes(q.status));
  const group = q => q.status === 'pending' ? 1 : 0;
  const at = q => q.status === 'pending' ? (q.scheduledAt || q.createdAt || 0)
    : (q.sentAt || q.claimedAt || q.failedAt || q.createdAt || 0);
  return items.sort((a, b) => group(a) - group(b) || at(a) - at(b)
    || (a.createdAt || 0) - (b.createdAt || 0) || String(a.id).localeCompare(String(b.id)));
}
function precedingSentItems(st, item, ctx = null) {
  return queueSequenceItems(st, ctx, { excludeId: item?.id || '' })
    .filter(q => q.status !== 'pending');
}
function choosePageForComment(st, candidates, sequenceItems = []) {
  const pool = [...new Map((candidates || []).filter(Boolean)
    .map(page => [page.id || pageCoordKey(page, st.platform) || page.name, page])).values()];
  if (!pool.length) return null;
  if (pool.length === 1) return pool[0];
  const sequence = (sequenceItems || []).filter(Boolean);
  const lastKeys = sequence.length ? itemIdentityKeys(st, sequence[sequence.length - 1]) : new Set();
  const notLast = pool.filter(page => !identityOverlap(pageIdentityKeys(page, st.platform), lastKeys));
  const usable = notLast.length ? notLast : pool;
  const recent = sequence.slice(-Math.max(8, Math.min(24, pool.length * 3)));
  const penalty = page => {
    const keys = pageIdentityKeys(page, st.platform);
    let score = 0;
    recent.forEach((item, i) => {
      if (identityOverlap(keys, itemIdentityKeys(st, item)))
        score += (i + 1) * (i + 1);
    });
    return score;
  };
  return usable.sort((a, b) => penalty(a) - penalty(b)
    || Math.max(a.lastAssignedAt || 0, a.lastUsedAt || 0) - Math.max(b.lastAssignedAt || 0, b.lastUsedAt || 0)
    || (a.sentCount || 0) - (b.sentCount || 0)
    || String(a.name || '').localeCompare(String(b.name || '')))[0];
}
function availablePagesForItem(st, item, ctx = null, { excludePageIds = [] } = {}) {
  return (st.pages || []).filter(page => page.enabled
    && (st.platform === 'tiktok' || page.token)
    && !(page.cooldownUntil > now())
    && !excludePageIds.includes(page.id)
    && (!ctx || !activeLease(ctx, pageCoordKey(page, ctx.platform))
      || activeLease(ctx, pageCoordKey(page, ctx.platform)).ownerId === ctx.ownerId));
}
function recheckBeforeDispatch(st, item, ctx = null) {
  const preceding = precedingSentItems(st, item, ctx);
  const precedingTexts = preceding.map(q => q.text);
  const itemAt = item.scheduledAt || item.createdAt || 0;
  const pendingOthers = queueSequenceItems(st, ctx, { excludeId: item.id })
    .filter(q => q.status === 'pending'
      && ((q.scheduledAt || q.createdAt || 0) < itemAt
        || ((q.scheduledAt || q.createdAt || 0) === itemAt
          && (q.createdAt || 0) < (item.createdAt || 0))));
  // Câu/ý đã gửi gần đây hoặc đang chờ gửi: huỷ bản sau, không pump trùng.
  if (isRecentDuplicateText(item.text, precedingTexts)
    || pendingOthers.slice(-RECENT_DUPLICATE_WINDOW)
      .some(q => isRecentDuplicateText(item.text, [q.text]))) {
    cancelPendingComment(st, item, now(), 'Chống lặp: trùng/gần trùng ý hoặc câu với comment gần đây/đang chờ — huỷ comment trước khi gửi (không mất lượt Page)');
    log(st, 'warn', `${item.error}: “${item.text}”`);
    return { cancelled: true, duplicateContent: true, error: item.error };
  }
  const intentError = intentGateError(item.text, precedingTexts);
  if (intentError) {
    cancelPendingComment(st, item, now(), `Chống lặp ý trước khi gửi: ${intentError} (không mất lượt Page)`);
    log(st, 'warn', `${item.error}: “${item.text}”`);
    return { cancelled: true, duplicateContent: true, error: item.error };
  }
  return null;
}
function avoidRepeatPageBeforeDispatch(st, item, assignedPage, ctx = null) {
  if (!assignedPage) return { page: null };
  const preceding = precedingSentItems(st, item, ctx);
  const last = preceding[preceding.length - 1];
  if (!last) return { page: assignedPage };
  const assignedKeys = pageIdentityKeys(assignedPage, st.platform);
  if (!identityOverlap(assignedKeys, itemIdentityKeys(st, last)))
    return { page: assignedPage };
  const alternatives = availablePagesForItem(st, item, ctx)
    .filter(page => !identityOverlap(pageIdentityKeys(page, st.platform), itemIdentityKeys(st, last)));
  if (!alternatives.length) return { page: assignedPage }; // không còn Page khả dụng khác
  const compatible = alternatives.filter(page => !pronounRoleError(item.text, page));
  if (!compatible.length) {
    cancelPendingComment(st, item, now(),
      `Chống lặp Page: ${assignedPage.name} vừa gửi comment trước, Page khác không hợp xưng hô của câu này — huỷ comment để không gửi 2 comment liên tiếp cùng Page (không mất lượt Page)`);
    log(st, 'warn', `${item.error}: “${item.text}”`);
    return { cancelled: true, duplicatePage: true, error: item.error };
  }
  const nextPage = choosePageForComment(st, compatible, preceding);
  item.triedPageIds = [...new Set([...(item.triedPageIds || []), assignedPage.id].filter(Boolean))];
  if (ctx) releaseCoordinationLease(ctx, assignedPage);
  item.pageId = nextPage.id; item.pageName = nextPage.name; item.suggestedPageId = nextPage.id; item.suggestedPageName = nextPage.name;
  item.error = '';
  log(st, 'info', `Chống lặp Page: ${assignedPage.name} vừa gửi comment trước, gán lại ${nextPage.name}.`);
  return { page: nextPage, reassigned: true };
}
function coordinationStatus(ctx) {
  const limits = coordinationLimits(ctx);
  const at = now();
  const leases = Object.values(ensureCoordination(ctx.state).leases)
    .filter(lease => String(lease.liveKey || lease.liveId) === ctx.liveKey && lease.expiresAt > at)
    .sort((a, b) => String(a.pageName).localeCompare(String(b.pageName)))
    .map(lease => ({ platform: lease.platform || ctx.platform, graphId: lease.graphId || '',
      username: lease.username || '', targetKey: lease.targetKey || lease.pageKey || '',
      pageName: lease.pageName, ownerLabel: lease.ownerLabel,
      mine: lease.ownerId === ctx.ownerId, expiresAt: lease.expiresAt }));
  const sentHourGlobal = coordinationQueue(ctx)
    .filter(q => q.status === 'sent' && q.sentMode !== 'dry_run' && q.sentAt > at - 3600e3).length;
  return {
    platform: ctx.platform, liveKey: ctx.liveKey, liveId: ctx.liveId, participants: limits.participants.length,
    activeParticipants: limits.participants.filter(x => x.stream.runState === 'running').length,
    ownerLabel: ctx.ownerLabel, leases,
    globalSpacingSec: limits.spacingSec, globalHourlyLimit: limits.hourlyLimit, sentHourGlobal,
  };
}
function registerCoordinationTranscript(ctx, text, { checkOnly = false } = {}) {
  const normalized = textKey(text).slice(0, 1000);
  if (!normalized) return { duplicate: false };
  const c = ensureCoordination(ctx.state);
  const at = now();
  for (const entry of Object.values(c.transcripts)) {
    if (String(entry.liveKey || entry.liveId) !== ctx.liveKey) continue;
    if ((entry.owners?.[ctx.ownerId] || 0) > at
        && (entry.normalized === normalized || textSimilarity(entry.normalized, normalized) >= 0.92))
      return { duplicate: true };
  }
  if (checkOnly) return { duplicate: false };
  const fingerprint = crypto.createHash('sha256').update(ctx.liveKey + '|' + normalized).digest('hex').slice(0, 24);
  const entry = c.transcripts[fingerprint] ||= { liveKey: ctx.liveKey, liveId: ctx.liveId, normalized, owners: {}, updatedAt: at };
  entry.normalized = normalized; entry.updatedAt = at;
  entry.owners[ctx.ownerId] = at + COORD_TRANSCRIPT_WINDOW_MS;
  touchCoordination(ctx);
  return { duplicate: false, fingerprint };
}

/* ---------- parse Facebook live/video ID ---------- */
function parseFbId(input) {
  const raw = String(input || '').trim();
  if (!raw) return { id: '', kind: '', needsResolve: false };
  if (/^\d{5,}$/.test(raw)) return { id: raw, kind: 'numeric', needsResolve: false };
  let url;
  try { url = new URL(/^https?:\/\//i.test(raw) ? raw : 'https://' + raw); } catch { return { id: '', kind: 'unknown', needsResolve: true, slug: raw }; }
  const host = url.hostname.toLowerCase().replace(/^(www\.|m\.|business\.|web\.)/, '');
  if (host !== 'facebook.com' && host !== 'fb.watch' && !host.endsWith('.facebook.com'))
    return { id: '', kind: 'foreign', slug: raw, needsResolve: false };
  const path = url.pathname;
  const q = url.searchParams;
  const num = (kind, v) => ({ id: v, kind, needsResolve: false });
  let m;
  if (q.get('v') && /^\d+$/.test(q.get('v'))) return num('watch', q.get('v'));
  if (q.get('story_fbid') && /^\d+$/.test(q.get('story_fbid'))) return num('story', q.get('story_fbid'));
  if (q.get('fbid') && /^\d+$/.test(q.get('fbid'))) return num('fbid', q.get('fbid'));
  if ((m = path.match(/\/(?:videos?|reels?|live|posts|permalink)\/(\d{5,})/))) return num('path', m[1]);
  if ((m = path.match(/\/(\d{5,})\/(?:videos?|live)\b/))) return num('path', m[1]);
  if ((m = path.match(/\/share\/[vrp]\/([\w-]+)/))) return { id: '', kind: 'share', slug: m[1], needsResolve: true };
  if ((m = path.match(/\/share\/([\w-]+)/))) return { id: '', kind: 'share', slug: m[1], needsResolve: true };
  if (host === 'fb.watch' && (m = path.match(/^\/([\w-]+)/))) return { id: '', kind: 'fb.watch', slug: m[1], needsResolve: true };
  if ((m = path.match(/\/watch\/?$/)) && q.get('v')) return { id: '', kind: 'watch', slug: q.get('v'), needsResolve: true };
  return { id: '', kind: 'unknown', slug: path.replace(/^\//, ''), needsResolve: true };
}
function extractFbCandidatesFromUrl(rawUrl, sourcePrefix = 'url') {
  const out = [];
  const seen = new Set();
  const add = (idVal, source) => {
    const v = String(idVal || '').trim();
    if (/^\d{5,}$/.test(v) && !seen.has(v)) { seen.add(v); out.push({ id: v, source }); }
  };
  const visit = (raw, depth = 0) => {
    if (!raw || depth > 2) return;
    const p = parseFbId(raw);
    if (p.id) add(p.id, `${sourcePrefix}:${p.kind || 'id'}`);
    try {
      const u = new URL(/^https?:\/\//i.test(raw) ? raw : 'https://' + raw);
      const q = u.searchParams;
      for (const k of ['v', 'story_fbid', 'fbid', 'live_video_id', 'video_id', 'post_id']) {
        if (q.get(k)) add(q.get(k), `${sourcePrefix}:param_${k}`);
      }
      for (const k of ['next', 'share_url', 'u', 'url']) {
        const nested = q.get(k);
        if (nested && /facebook\.com|fb\.watch/i.test(nested)) visit(nested, depth + 1);
      }
    } catch { /* ignore invalid URL */ }
  };
  visit(rawUrl, 0);
  return out;
}
function extractFbCandidatesFromHtml(html, sourcePrefix = 'html') {
  const out = [];
  const seen = new Set();
  const add = (idVal, source) => {
    const v = String(idVal || '').trim();
    if (/^\d{8,}$/.test(v) && !seen.has(v)) { seen.add(v); out.push({ id: v, source }); }
  };
  const text = String(html || '').slice(0, 250000);
  if (!text) return out;
  for (const re of [
    /<meta[^>]+property=["']og:url["'][^>]+content=["']([^"']+)["']/gi,
    /<link[^>]+rel=["']canonical["'][^>]+href=["']([^"']+)["']/gi,
    /<meta[^>]+property=["']al:(?:ios|android):url["'][^>]+content=["']([^"']+)["']/gi,
  ]) {
    for (const m of text.matchAll(re)) {
      for (const c of extractFbCandidatesFromUrl(m[1], `${sourcePrefix}:meta`)) add(c.id, c.source);
    }
  }
  for (const [re, label] of [
    [/"post_id"\s*:\s*"?(\d{8,})"?/g, `${sourcePrefix}:post_id`],
    [/"video_id"\s*:\s*"?(\d{8,})"?/g, `${sourcePrefix}:video_id`],
    [/"live_video_id"\s*:\s*"?(\d{8,})"?/g, `${sourcePrefix}:live_video_id`],
    [/"story_fbid"\s*:\s*"?(\d{8,})"?/g, `${sourcePrefix}:story_fbid`],
    [/fb:\/\/(?:video|post|live)\/(\d{8,})/gi, `${sourcePrefix}:applink`],
    [/\/(?:videos?|posts|permalink|live)\/(\d{8,})/gi, `${sourcePrefix}:path`],
  ]) {
    for (const m of text.matchAll(re)) add(m[1], label);
  }
  return out;
}
function mergeFbCandidates(...lists) {
  const out = [];
  const seen = new Set();
  for (const list of lists) {
    for (const item of list || []) {
      const idVal = String(item?.id || '').trim();
      if (!/^\d{5,}$/.test(idVal) || seen.has(idVal)) continue;
      seen.add(idVal);
      out.push({ id: idVal, source: item.source || 'unknown' });
    }
  }
  return out;
}
// Best-effort resolve link rút gọn (fb.watch/share) qua redirect; chỉ host Facebook để tránh SSRF.
async function resolveFbUrl(raw, fetchImpl) {
  let current = /^https?:\/\//i.test(raw) ? raw : 'https://' + raw;
  const hops = [current];
  let candidates = extractFbCandidatesFromUrl(current, 'input');
  let firstParsed = null;
  for (let hop = 0; hop < 5; hop++) {
    const u = new URL(current);
    if (!/(^|\.)facebook\.com$/.test(u.hostname) && u.hostname !== 'fb.watch') return null;
    const r = await (fetchImpl || doFetch)(current, { redirect: 'manual', signal: AbortSignal.timeout(4000) });
    const loc = r.headers?.get?.('location');
    if (!loc) {
      if (typeof r.text === 'function') {
        try {
          const html = await r.text();
          candidates = mergeFbCandidates(candidates, extractFbCandidatesFromHtml(html, `hop${hop}_html`));
        } catch { /* ignore body read error */ }
      }
      const parsed = parseFbId(current);
      if (parsed.id) return { ...parsed, finalUrl: current, hops, candidates };
      if (candidates.length) return { id: candidates[0].id, kind: 'html', needsResolve: false, finalUrl: current, hops, candidates };
      return null;
    }
    current = new URL(loc, current).toString();
    hops.push(current);
    candidates = mergeFbCandidates(candidates, extractFbCandidatesFromUrl(current, `hop${hop + 1}`));
    const parsed = parseFbId(current);
    if (parsed.id) {
      firstParsed = parsed;
      return { ...firstParsed, finalUrl: current, hops, candidates };
    }
  }
  return candidates.length ? { id: candidates[0].id, kind: 'resolved', needsResolve: false, finalUrl: current, hops, candidates } : null;
}
async function verifyFbLiveObject(st, initialCandidates, opts = {}) {
  const fetchFn = opts.fetchImpl || graphFetch;
  const pages = (st.pages || []).filter(p => p.enabled && p.token)
    .sort((a, b) => (a.verificationStatus === 'verified' ? 0 : 1) - (b.verificationStatus === 'verified' ? 0 : 1));
  const tokens = pages.map(p => ({ pageName: p.name || '', token: decryptToken(p.token) })).filter(x => x.token);
  let candidates = mergeFbCandidates(initialCandidates);
  if (!tokens.length) {
    return {
      status: 'unverified',
      verifiedId: candidates[0]?.id || '',
      error: '',
      reason: 'Chưa có Page token để kiểm chứng Graph object ID',
      trace: [],
    };
  }
  if (!candidates.length) {
    return {
      status: 'failed',
      verifiedId: '',
      error: 'Không tách được ứng viên Graph object ID từ link',
      reason: 'Không có ứng viên ID nào để kiểm chứng qua Graph',
      trace: [],
    };
  }
  const trace = [];
  let htmlFetched = false;
  const graphGet = async (path, token) => {
    const r = await fetchFn(`https://graph.facebook.com/v21.0/${path}${path.includes('?') ? '&' : '?'}access_token=${encodeURIComponent(token)}`);
    let j = {};
    try { j = await r.json(); } catch { j = {}; }
    return { r, j };
  };
  // Verify đọc object KHÁC quyền comment: Page token có pages_manage_engagement
  // (POST /{id}/comments, đã bump được live Page khác) nhưng chưa chắc đọc được
  // node video của Page khác (GET /{id}?fields=id trả Graph #10). Vì vậy thử
  // MỌI Page đang bật (dispatch xoay Page), probe thêm comments edge, và #10 ở
  // khâu đọc chỉ là "chưa verify được" chứ không chặn chạy oan; dispatch thật
  // mới là phép thử comment, lỗi #10/100-33 ở dispatch sẽ dừng + báo đỏ.
  const tryCandidates = async (list) => {
    for (const cand of list) {
      for (const { pageName, token } of tokens) {
        try {
          const { r, j } = await graphGet(`${encodeURIComponent(cand.id)}?fields=id`, token);
          if (r.ok && j?.id) {
            const chosenId = String(j.id);
            trace.push({ id: cand.id, source: cand.source, pageName, ok: true, graphId: chosenId, message: 'OK' });
            return {
              status: 'verified', verifiedId: chosenId, error: '',
              reason: `Chọn ID ${chosenId} (nguồn: ${cand.source}, Page ${pageName}) — Graph GET fields=id hợp lệ`,
              trace,
            };
          }
          const code = j?.error?.code ?? null;
          const subcode = j?.error?.error_subcode ?? null;
          const message = String(j?.error?.message || `HTTP ${r.status || 'error'}`);
          if (code === 10) {
            const probe = await graphGet(`${encodeURIComponent(cand.id)}/comments?fields=id&limit=1`, token);
            if (probe.r.ok && Array.isArray(probe.j?.data)) {
              trace.push({ id: cand.id, source: cand.source, pageName, ok: true, graphId: cand.id, message: 'OK qua comments edge (GET node bị Graph #10)' });
              return {
                status: 'verified', verifiedId: cand.id, error: '',
                reason: `Chọn ID ${cand.id} (nguồn: ${cand.source}, Page ${pageName}) — GET node bị Graph #10 nhưng comments edge đọc được`,
                trace,
              };
            }
            const pcode = probe.j?.error?.code ?? code;
            const psub = probe.j?.error?.error_subcode ?? subcode;
            const pmsg = String(probe.j?.error?.message || message);
            trace.push({ id: cand.id, source: cand.source, pageName, ok: false, code: pcode, subcode: psub, kind: classifyGraphError(pcode, psub, pmsg), message: pmsg });
          } else {
            trace.push({ id: cand.id, source: cand.source, pageName, ok: false, code, subcode, kind: classifyGraphError(code, subcode, message), message });
          }
        } catch (e) {
          trace.push({ id: cand.id, source: cand.source, pageName, ok: false, code: null, subcode: null, kind: 'other', message: String(e?.message || e) });
        }
      }
    }
    return null;
  };
  const firstHit = await tryCandidates(candidates);
  if (firstHit) return firstHit;
  const htmlTarget = opts.finalUrl || st.liveUrl;
  if (!htmlFetched && htmlTarget && /^https?:\/\/(?:[\w-]+\.)?(?:facebook\.com|fb\.watch)\//i.test(htmlTarget)) {
    htmlFetched = true;
    try {
      const hr = await (opts.fetchImpl || doFetch)(htmlTarget, { redirect: 'follow', signal: AbortSignal.timeout(4000) });
      const extraUrlCands = hr?.url ? extractFbCandidatesFromUrl(hr.url, 'final_url') : [];
      const html = typeof hr?.text === 'function' ? await hr.text() : '';
      const extraHtmlCands = extractFbCandidatesFromHtml(html, 'final_html');
      const existing = new Set(candidates.map(c => c.id));
      const added = mergeFbCandidates(extraUrlCands, extraHtmlCands).filter(c => !existing.has(c.id));
      if (added.length) {
        candidates = mergeFbCandidates(candidates, added);
        const secondHit = await tryCandidates(added);
        if (secondHit) return secondHit;
      }
    } catch { /* giữ trace đã thử */ }
  }
  const last = trace[trace.length - 1];
  const errSummary = last
    ? (last.code != null ? `Graph ${last.code}${last.subcode != null ? '/' + last.subcode : ''}: ` : '') + last.message
    : 'Không load được object trên Graph';
  // Toàn bộ lỗi đều là Graph #10 (app/token không có quyền ĐỌC object này):
  // không kết luận comment không được. Cho chạy, dispatch POST comments là
  // phép thử thật; nếu POST cũng bị #10/100-33 dispatch tự dừng + báo đỏ.
  // Chỉ kết luận failed khi MỌI lượt thử đều là object_not_found (100/33):
  // ID thật sự sai. Lỗi hỗn hợp #10/token/rate-limit/mạng là chưa kết luận
  // được quyền comment -> unverified, cho chạy, dispatch thử từng Page.
  const kinds = [...new Set(trace.map(t => t.kind || classifyGraphError(t.code, t.subcode, t.message)))];
  if (trace.length && !kinds.every(k => k === 'object_not_found')) {
    const permCand = trace.find(t => t.kind === 'permission');
    return {
      status: 'unverified',
      verifiedId: permCand?.id || candidates[0]?.id || '',
      error: '',
      reason: `Graph #10/lỗi đọc object — chưa verify được object qua khâu đọc (${kinds.map(k => GRAPH_KIND_LABEL[k] || k).join(', ')}; ${errSummary}) — quyền đọc node video Page khác khác quyền comment pages_manage_engagement, không chặn chạy; dispatch sẽ thử từng Page, mọi Page đều bị từ chối mới dừng và báo đỏ`,
      trace,
    };
  }
  return {
    status: 'failed',
    verifiedId: '',
    error: errSummary,
    reason: `Đã thử ${trace.length} lượt (${trace.map(t => `${t.id}[${t.source}/${t.pageName}]`).join(', ')}) nhưng Graph GET fields=id đều thất bại: ${errSummary}`,
    trace,
  };
}

/* ---------- normalize teencode: ranh giới từ Unicode, 1 kiểu/comment, dấu chấm cuối ---------- */
const TEEN = [['chị', ['cj', 'c']], ['anh', ['a']], ['em', ['e']], ['không', ['ko', 'k', 'kh']],
  ['được', ['đc', 'dc']], ['với', ['vs']], ['luôn', ['lun']], ['mình', ['mk', 'm']],
  ['bao nhiêu', ['bnhieu', 'bn']], ['hôm nay', ['hnay']], ['trước', ['trc']],
  ['rồi', ['r']], ['nhiều', ['nhiu']], ['thôi', ['thui']]];
// Viết tắt đời thường hay gặp khi comment livestream làm đẹp. Danh sách để
// AI chọn đúng ngữ cảnh, không phải để nhồi vào mọi câu: mỗi comment chỉ
// khoảng 1–3 viết tắt/teencode nhẹ, phần còn lại gần đúng chính tả.
const COMMON_ABBREVIATIONS = [
  'cj/c = chị', 'e = em', 'a = anh', 'mk/m = mình', 'k/ko/kh = không',
  'vs = với', 'đc/dc = được', 'r = rồi', 'z/v = vậy', 'nhiu = nhiều',
  'bnhieu/bn = bao nhiêu', 'ib = inbox/nhắn tin', 'tv = tư vấn',
  'dv = dịch vụ', 'km = khuyến mãi', 'hs = học sinh', 'sv = sinh viên',
  'trc = trước', 'h = giờ/hôm nay tùy ngữ cảnh', 'hnay = hôm nay',
  'lun = luôn', 'thui = thôi', 'ak = ạ (chỉ thỉnh thoảng)',
  'nha/nè/á/ơi = hạt cuối câu tự nhiên',
];
const escRe = s => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
// (?<![\p{L}\p{M}]) ... (?![\p{L}\p{M}]): "kem" không thành "ke", "nhanh" không thành "nha", "chịu" không thành "cju"
const wordRe = phrase => new RegExp(`(?<![\\p{L}\\p{M}])${escRe(phrase)}(?![\\p{L}\\p{M}])`, 'giu');
// Khớp từ khóa theo ranh giới từ: 'da' không khớp 'dang', 'tem' không khớp 'system', 'mã' không khớp 'mạnh'
const hasPhrase = (text, phrases) => phrases.some(ph => wordRe(ph).test(String(text || '')));
const stripDiacritics = s => s.normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd').replace(/Đ/g, 'D');
const KEY_MAP = { cj: 'chi', c: 'chi', ko: 'khong', k: 'khong', kh: 'khong', khog: 'khong', dc: 'duoc', vs: 'voi', lun: 'luon', mk: 'minh', m: 'minh', hnay: 'hom nay', bn: 'bao nhieu', bnhieu: 'bao nhieu', nhiu: 'nhieu', e: 'em', a: 'anh', lm: 'lam', trc: 'truoc', v: 'vay', z: 'vay', r: 'roi', ib: 'inbox', tv: 'tu van', dv: 'dich vu', km: 'khuyen mai', hs: 'hoc sinh', sv: 'sinh vien', thui: 'thoi', ak: 'a' };
const TEXT_KEY_CACHE = new Map();
const textKey = s => {
  const raw = String(s || '');
  let out = TEXT_KEY_CACHE.get(raw);
  if (out === undefined) {
    out = stripDiacritics(raw.toLowerCase()).replace(/[^\p{L}\p{N} ]/gu, '')
      .split(/\s+/).filter(Boolean).map(w => KEY_MAP[w] || w).join(' ').trim();
    if (TEXT_KEY_CACHE.size >= 5000) TEXT_KEY_CACHE.clear();
    TEXT_KEY_CACHE.set(raw, out);
  }
  return out;
};
const UNTEEN = [['cj', 'chị'], ['ko', 'không'], ['đc', 'được'], ['dc', 'được'], ['vs', 'với'], ['lun', 'luôn'], ['mk', 'mình'], ['hnay', 'hôm nay'], ['bn', 'bao nhiêu'], ['bnhieu', 'bao nhiêu'], ['nhiu', 'nhiều'], ['trc', 'trước'], ['thui', 'thôi'], ['dv', 'dịch vụ'], ['km', 'khuyến mãi'], ['tv', 'tư vấn'], ['hs', 'học sinh'], ['sv', 'sinh viên']];

const PAGE_VOICES = [
  { id: 'sinh-vien', label: 'sinh viên hỏi giá/điều kiện', self: 'e', host: 'cj', typing: 'medium' },
  { id: 'chi-35', label: 'chị gái 35t, lo tự nhiên', self: 'chị', host: 'em', typing: 'light' },
  { id: 'u40', label: 'U40 muốn căng bóng/trẻ hơn', self: 'c', host: 'e', typing: 'light' },
  { id: 'me-bim', label: 'mẹ bỉm ít thời gian', self: 'e', host: 'c', typing: 'medium' },
  { id: 'khach-nam', label: 'khách nam hỏi ngắn gọn', self: 'a', host: 'shop', typing: 'medium' },
  { id: 'dat-me', label: 'dắt mẹ đi làm, hỏi cho mẹ', self: 'e', host: 'cj', typing: 'light' },
  { id: 'phu-huynh', label: 'phụ huynh hỏi cho con mụn dậy thì', self: 'chị', host: 'em', typing: 'medium' },
  { id: 'tung-lam', label: 'khách từng làm chỗ khác, hay chen trải nghiệm', self: 'mk', host: 'b', typing: 'heavy' },
];
function stableHash(value) {
  let h = 2166136261;
  for (const ch of String(value || '')) { h ^= ch.codePointAt(0); h = Math.imul(h, 16777619); }
  return h >>> 0;
}
function pagePersonaStyle(page) {
  const identity = page?.graphId || page?.username || page?.id || page?.name || 'page-mac-dinh';
  const hash = stableHash(identity);
  const voice = PAGE_VOICES.find(v => v.id === page?.personaVoice) || PAGE_VOICES[hash % PAGE_VOICES.length];
  const typing = ['light', 'medium', 'heavy'].includes(page?.personaTypingStyle)
    ? page.personaTypingStyle : voice.typing;
  return { ...voice, typing, hash };
}
const PRONOUN_CANON = { em:'em', e:'em', 'chị':'chị', c:'chị', cj:'chị', anh:'anh', a:'anh',
  'mình':'mình', mk:'mình', m:'mình', 'bạn':'bạn', b:'bạn', shop:'shop' };
const pronounCanon = v => PRONOUN_CANON[String(v || '').toLowerCase()] || String(v || '').toLowerCase();
const pronounVariants = canon => Object.keys(PRONOUN_CANON).filter(k => PRONOUN_CANON[k] === canon);
// Mỗi Page một cặp xưng hô cố định: khách (self) hỏi host (host).
// Chặn comment lẫn đại từ ngoài cặp, tự trả lời như host/shop, hoặc đổi vai
// giữa câu (vd Page xưng chị/gọi host em nhưng viết "em ơi chị báo giá giúp em").
function pronounRoleError(text, page) {
  if (!page) return null;
  const style = pagePersonaStyle(page);
  const self = pronounCanon(style.self), host = pronounCanon(style.host);
  const raw = String(text || '').toLowerCase();
  const tokens = raw.replace(/[^\p{L}\p{N}\s]/gu, ' ').split(/\s+/).filter(Boolean);
  const found = [...new Set(tokens.map(t => PRONOUN_CANON[t]).filter(Boolean))];
  const outside = found.filter(x => x !== self && x !== host);
  if (outside.length)
    return `comment lộn xưng hô: Page xưng “${style.self}” gọi host “${style.host}” nhưng có “${outside.join(', ')}”`;
  const S = `(?:${pronounVariants(self).map(escRe).join('|')})`;
  const H = `(?:${pronounVariants(host).map(escRe).join('|')})`;
  const key = ` ${raw.replace(/[^\p{L}\p{N}\s]/gu, ' ').replace(/\s+/g, ' ')} `;
  const hostVoice = [
    new RegExp(`^\\s*${S}\\s+ơi\\b`, 'iu'), // tự gọi mình như gọi host
    new RegExp(`\\b${S}\\s+(?:báo|tư vấn|giải thích|nói lại|hướng dẫn|gửi|hỗ trợ)\\b[^.]{0,30}\\bgiúp\\s+${H}\\b`, 'iu'),
    new RegExp(`\\b${S}\\s+(?:sẽ\\s+)?(?:tư vấn|báo giá|gửi|hỗ trợ|inbox|nhắn)\\b`, 'iu'),
    new RegExp(`\\b${H}\\s+(?:yên tâm|cứ yên tâm|để lại|inbox|ib|nhắn tin|comment|chốt|đăng ký)\\b`, 'iu'),
    new RegExp(`\\b(?:inbox|ib|nhắn|comment)\\s+(?:cho\\s+)?${S}\\b`, 'iu'),
    new RegExp(`\\bcảm ơn\\s+${S}\\b`, 'iu'),
    /\bbên\s+(?:mình|mk|m|shop)\b/iu,
    /\b(?:deal|ưu đãi|giá này)\s+(?:này\s+)?chỉ còn\b/iu,
    /\bchỉ còn trong live\b/iu,
  ];
  // "bên em/chị" chỉ đúng khi đó là phía host; phía khách tự xưng là lộn vai shop.
  if (new RegExp(`\\bbên\\s+${S}\\b`, 'iu').test(key)) return 'comment lộn vai: khách tự nói như phía shop/host';
  if (hostVoice.some(re => re.test(key)))
    return `comment lộn vai người hỏi/người trả lời: Page xưng “${style.self}” gọi host “${style.host}”`;
  return null;
}
const TEENCODE_MARKER_RE = /(?<![\p{L}\p{M}])(?:e|c|cj|a|mk|m|ko|k|kh|khog|đc|dc|vs|v|z|lm|trc|gòi|goi|hnay|bn|bnhieu|lun|nhiu|ib|tv|dv|km|hs|sv|r|h|thui|ak)(?![\p{L}\p{M}])/iu;
const hasTeencode = text => TEENCODE_MARKER_RE.test(String(text || ''));
const ABBREVIATION_TOKENS = new Set([
  'e', 'c', 'cj', 'a', 'mk', 'm', 'ko', 'k', 'kh', 'khog', 'đc', 'dc', 'vs',
  'v', 'z', 'lm', 's', 'trc', 'gòi', 'goi', 'hnay', 'bn', 'bnhieu', 'lun',
  'nhiu', 'ib', 'tv', 'dv', 'km', 'hs', 'sv', 'r', 'h', 'thui', 'ak',
]);
const HARD_TEENCODE_TOKENS = new Set(['lm', 's', 'khog', 'gòi', 'goi']);
// Từ tiếng Việt bỏ dấu thường gặp: dùng để nhận diện câu bỏ dấu dày đặc,
// không tính tên dịch vụ/tiếng Anh/số. Hạt nha/nè/á/ơi là tự nhiên, không phạt.
const UNDIACRITIC_WORDS = new Set([
  'may', 'moi', 'da', 'em', 'chi', 'anh', 'minh', 'nay', 'hom', 'bao', 'nhieu',
  'lam', 'sao', 'het', 'khong', 'duoc', 'voi', 'roi', 'luon', 'truoc', 'sau',
  'gia', 'combo', 'dich', 'vu', 'khuyen', 'mai', 'tu', 'van', 'hoc', 'sinh',
  'vien', 'can', 'muon', 'so', 'dau', 'sung', 'kieng', 'dep', 'nhin', 'thay',
  'form', 'ben', 'cho', 'khac', 'qua', 'day', 'sua', 'luon', 'dang', 'bong',
  'nhe', 'nha', 'ne', 'a', 'oi', 'vay', 'the', 'nao', 'khi', 'thi', 'la', 'co',
  'bi', 'tro', 'do', 'xanh', 'thua', 'kho', 'mun', 'an', 'yeu', 'phun', 'xam',
  'goi', 'trong', 'phut', 'kem', 'duong', 'cuoi', 'bet', 'dinh', 'mien', 'phi',
]);
function commentTokens(text) {
  return String(text || '').toLowerCase()
    .replace(/[^\p{L}\p{N}\s]/gu, ' ').split(/\s+/).filter(Boolean);
}
function teencodeDensity(text) {
  const tokens = commentTokens(text);
  const abbreviationCount = tokens.filter(w => ABBREVIATION_TOKENS.has(w)).length;
  const hardCount = tokens.filter(w => HARD_TEENCODE_TOKENS.has(w)).length;
  let maxConsecutive = 0, consecutive = 0;
  for (const w of tokens) {
    const denseToken = ABBREVIATION_TOKENS.has(w)
      || (UNDIACRITIC_WORDS.has(w) && stripDiacritics(w) === w && !['nha', 'ne', 'a', 'oi'].includes(w));
    consecutive = denseToken ? consecutive + 1 : 0;
    maxConsecutive = Math.max(maxConsecutive, consecutive);
  }
  const undiacriticCount = tokens.filter(w =>
    UNDIACRITIC_WORDS.has(w) && stripDiacritics(w) === w).length;
  const ratio = tokens.length ? abbreviationCount / tokens.length : 0;
  const tooDense = abbreviationCount > 3
    || hardCount > 1
    || maxConsecutive >= 5
    || (tokens.length >= 9 && ratio > 0.34)
    || (tokens.length >= 9 && undiacriticCount / tokens.length > 0.72);
  return { tokens: tokens.length, abbreviationCount, hardCount, maxConsecutive,
    undiacriticCount, ratio, tooDense };
}
function applyPageVoice(s, page, { full = false } = {}) {
  if (!page) return s;
  const style = pagePersonaStyle(page);
  const fullForm = { e: 'em', c: 'chị', cj: 'chị', a: 'anh', mk: 'mình', m: 'mình', b: 'bạn' };
  const self = full ? (fullForm[style.self] || style.self) : style.self;
  const host = full ? (fullForm[style.host] || style.host) : style.host;
  // Fallback/template thường viết em -> chị. Đổi theo giọng cố định của Page
  // bằng placeholder để không swap ngược hai lần.
  let out = s
    .replace(wordRe('em'), '\uE000')
    .replace(wordRe('chị'), '\uE001')
    .replace(wordRe('e'), '\uE000')
    .replace(wordRe('cj'), '\uE001')
    .replace(wordRe('c'), '\uE001');
  out = out.replaceAll('\uE000', self).replaceAll('\uE001', host);
  return out;
}
/* Thuật ngữ STT/CC nghe sai (28/12/2026, chị sửa rõ): transcript ghi
   "tắm trắng" thành "8 trắng" thì BỎ comment đó, không tự chuẩn hóa đoán
   thành tắm trắng. QC chặn mọi comment chứa cụm nghe sai tương tự, hệ
   thống sinh lại ý khác an toàn hoặc bỏ lượt. */
const STT_MISHEARD_TERMS = [
  /(?:8|tám|tam)\s+trắng/iu, /phun\s+(?:săm|xam|sâm)(?![\p{L}\p{M}])/iu,
  /reju\s+ran/iu, /phi\s+lơ/iu, /bô\s+tốc/iu, /mê\s+sô/iu,
  /la\s+(?:ze|ser)(?![\p{L}\p{M}])/iu, /triệt\s+nong/iu,
  /nâng\s+co(?![\p{L}\p{M}])/iu, /căng\s+bống/iu,
];
function canonicalizeServiceTerms(text) {
  // Giữ nguyên văn: không đoán sửa thuật ngữ. Việc chặn nằm ở QC/validate.
  return String(text || '');
}
function strangeServiceTermError(text, contextText = '') {
  const s = String(text || '');
  for (const re of STT_MISHEARD_TERMS) {
    const m = s.match(re);
    if (m) return `thuật ngữ STT nghe sai “${m[0]}” — bỏ comment này, không tự đoán sửa, sinh ý khác an toàn hoặc bỏ lượt`;
  }
  const m = s.match(/(?<![\p{L}\p{M}\d])\d+\s+(trắng|xăm|mày|môi|da|tóc|lông|nám|mụn)(?![\p{L}\p{M}])/iu);
  if (m) return `thuật ngữ dịch vụ lạ “${m[0]}” (STT nghe sai) — bỏ comment này, sinh ý khác an toàn hoặc bỏ lượt`;
  if (/(?<![\p{L}\p{M}])ủ\s+trắng(?![\p{L}\p{M}])/iu.test(s) && /(?<![\p{L}\p{M}])tắm\s+trắng(?![\p{L}\p{M}])/iu.test(String(contextText || ''))
    && !/(?<![\p{L}\p{M}])ủ\s+trắng(?![\p{L}\p{M}])/iu.test(String(contextText || '')))
    return 'host nói tắm trắng nhưng comment viết ủ trắng — bỏ comment này, sinh ý khác an toàn';
  return '';
}
function normalize(t, st, page, { templateVoice = false, contextText = '' } = {}) {
  let s = canonicalizeServiceTerms(String(t || '').trim().replace(/\s+/g, ' '), contextText);
  const letters = s.replace(/[^\p{L}]/gu, '');
  if (letters.length > 3 && letters === letters.toUpperCase()) s = s.toLowerCase();
  const correct = page?.personaSpelling === 'correct';
  const lowKnowledge = !page || page.personaKnowledge !== 'medium';
  if (lowKnowledge) s = s.replace(/collagen|elastin|HA phân tử (nhỏ|lớn)|peptide|retinol|niacinamide/gi, 'cái này');
  if (correct) {
    for (const [from, to] of UNTEEN) s = s.replace(wordRe(from), to);
  } else {
    const style = pagePersonaStyle(page);
    // Comment AI đã có từ 2 viết tắt thì giữ xưng hô dạng đầy đủ, tránh
    // normalize tự cộng thêm e/c/cj làm câu thành teencode dày.
    // Chỉ template fallback (viết sẵn em=khách, chị=host) mới đổi giọng.
    // AI/bank đã theo cặp xưng hô của Page: đổi nữa sẽ đảo vai em/chị.
    if (templateVoice) s = applyPageVoice(s, page, { full: teencodeDensity(s).abbreviationCount >= 2 });
    const contentHash = stableHash(`${style.hash}|${textKey(s)}`);
    // Kiểu gõ cố định theo Page nhưng tiết chế để không nhìn giả:
    // light gần đúng chính tả/có ạ, medium tắt nhẹ, heavy chỉ thỉnh thoảng
    // tắt vừa. Không Page nào bỏ dấu/teencode dày ở mọi comment.
    const jitter = contentHash % 100;
    const intensity = style.typing === 'heavy'
      ? (jitter < 20 ? 'heavy' : 'medium')
      : style.typing === 'medium'
        ? (jitter < 35 ? 'light' : 'medium')
        : (jitter < 82 ? 'light' : 'medium');
    const abbreviationBudget = intensity === 'light' ? 2 : 3;
    const initialAbbreviations = teencodeDensity(s).abbreviationCount;
    const customRules = st?.rules?.length
      ? st.rules.filter(r => r.enabled && r.fromText && ruleVariants(r).length)
          .sort((a, b) => b.fromText.length - a.fromText.length)
          .map(r => [r.fromText, ruleVariants(r)])
      : null;
    if (customRules) {
      for (const [from, vars] of customRules) {
        if (teencodeDensity(s).abbreviationCount >= abbreviationBudget) break;
        // Đã có đủ viết tắt thì giữ xưng hô đầy đủ, không để rule mặc định
        // cộng thêm cj/e/a/mk làm câu nhìn giả.
        if (initialAbbreviations >= 2 && ['chị', 'em', 'anh', 'mình'].includes(from.toLowerCase())) continue;
        const fixed = vars[style.hash % vars.length];
        // Chỉ thay lần đầu để một rule không vượt ngân sách viết tắt.
        s = s.replace(new RegExp(wordRe(from).source, 'iu'), () => fixed);
      }
    }
    const fixedNo = style.hash % 3 === 0 ? 'ko' : style.hash % 3 === 1 ? 'k' : 'kh';
    const replacements = [
      ['bao nhiêu', intensity === 'light' ? 'bao nhiêu' : 'bnhieu'],
      ['hôm nay', intensity === 'light' ? 'hôm nay' : 'hnay'],
      ['không', fixedNo],
      ['được', 'đc'],
      ['với', 'vs'],
      ['luôn', intensity === 'light' ? 'luôn' : 'lun'],
      ['mình', style.self === 'mk' ? 'mk' : 'mình'],
      ['vậy', intensity === 'heavy' ? 'z' : 'v'],
      ['dịch vụ', intensity === 'heavy' ? 'dv' : 'dịch vụ'],
      ['khuyến mãi', intensity === 'heavy' ? 'km' : 'khuyến mãi'],
      ['tư vấn', intensity === 'heavy' ? 'tv' : 'tư vấn'],
      ['học sinh', intensity === 'light' ? 'học sinh' : 'hs'],
      ['sinh viên', intensity === 'light' ? 'sinh viên' : 'sv'],
      ['nhiều', intensity === 'light' ? 'nhiều' : 'nhiu'],
      ['thôi', intensity === 'light' ? 'thôi' : 'thui'],
    ];
    if (intensity !== 'light') {
      replacements.push(
        ['trước', intensity === 'heavy' ? 'trc' : 'trước'],
        ['rồi', intensity === 'heavy' ? 'r' : 'rồi'],
      );
    }
    // Ngân sách viết tắt: light tối đa 2, medium/heavy tối đa 3. Đếm cả
    // xưng hô tắt đã có sẵn; chỉ thay một lần mỗi quy tắc và dừng khi đủ.
    for (const [from, to] of replacements) {
      if (from === to) continue;
      if (teencodeDensity(s).abbreviationCount >= abbreviationBudget) break;
      s = s.replace(new RegExp(wordRe(from).source, 'iu'), to);
    }
    if (s && !hasTeencode(s)) {
      // Mọi comment có một hạt viết tắt nhẹ, không biến cả câu thành teencode.
      const particle = intensity === 'heavy' ? 'z' : 'v';
      s = s.replace(/[!?…]+$/u, '').replace(/\.+$/u, '') + ' ' + particle;
    }
  }
  const forceLowercase = !correct
    && (page?.personaSpelling === 'natural' || st?.lowercaseStart !== false);
  if (s && forceLowercase) s = s.toLowerCase();
  s = s.replace(/[!?…]+$/u, '').replace(/\.+$/u, '');
  if (s) s += '.';
  return s;
}

/* ---------- sinh comment theo host + persona, đa dạng, không lặp gần đây ---------- */
const TOPICS = [
  [['giá','ưu đãi','giảm','khuyến mãi','sale','voucher','mã'], [
    'chị ơi giá này còn giảm nữa không ạ', 'ưu đãi hôm nay còn bao nhiêu vậy chị',
    'giá trên live rẻ hơn mua ngoài nhiều không chị', 'em mua hai cái có được giảm thêm không ạ',
    'mã giảm còn dùng được không chị ơi', 'chị báo lại giá giúp em với ạ em mới vào',
    'giá này áp dụng tới khi nào vậy chị', 'điều kiện nhận ưu đãi này là gì vậy chị',
    'em mua một cái có được giá trên live không ạ', 'giá này đã gồm phí ship chưa chị',
    'ưu đãi này áp dụng cho khách mới không chị', 'em đặt hôm nay thì khi nào hết giá này ạ',
    'mua combo thì tính giá sao vậy chị', 'có trả góp được không chị ơi',
    'em sinh viên thì giá này còn bớt được không chị', 'mẹ em muốn làm thì combo tính sao vậy chị',
    'anh hỏi cho vợ, giá hôm nay giữ tới mấy giờ vậy shop', 'em 35t rồi, ưu đãi này em áp dụng được không chị',
    'giá này có gồm dặm lại không chị', 'em đặt lịch trước thì có giữ giá live không chị',
    'mua hai người đi chung có giảm thêm không chị', 'combo này chia ra mỗi buổi nhiêu vậy chị',
    'em mới vào chưa nghe giá, chị nhắc lại giúp em với ạ', 'ưu đãi này còn mấy suất vậy chị',
    'em đặt lịch tuần sau còn giữ giá live không chị', 'giá này có phát sinh thêm phí gì không chị',
    'em muốn làm thử một buổi trước có giá riêng không chị', 'combo tặng kèm còn áp dụng hôm nay không chị',
    'em ở tỉnh xa lên làm có hỗ trợ lịch cuối tuần không chị', 'ưu đãi này khách cũ quay lại có được không chị']],
  [['khô','cấp ẩm','bong','nứt','thiếu ẩm'], [
    'da em khô bong nhẹ bôi có châm chích không ạ', 'bôi mỗi lần ít thôi hay nhiều mới đỡ khô ạ',
    'da khô dùng mấy hôm thì mềm lại vậy chị', 'mùa này da em khô lắm dùng có đỡ không chị',
    'da em khô quanh miệng dùng có rát không chị', 'bôi sáng tối luôn hay chỉ tối vậy chị',
    'dùng chung kem dưỡng cũ của em được không chị', 'bao lâu thì da bớt bong vậy chị']],
  [['nhạy cảm','đỏ','rát','kích ứng','mẩn'], [
    'da em hay đỏ dùng có xót không chị', 'da nhạy cảm có dùng được không ạ',
    'em sợ kích ứng, chị hướng dẫn em test trước với ạ', 'da đang đỏ có nên chờ hết đỏ mới dùng không chị',
    'dùng lần đầu nên thử ở vùng nào vậy chị', 'nếu bị rát thì ngưng bao lâu vậy chị']],
  [['ship','giao hàng','vận chuyển','phí ship','cod'], [
    'ship về tỉnh mất mấy ngày vậy chị', 'có freeship không chị ơi', 'nhận hàng kiểm tra rồi mới trả tiền được không ạ',
    'ship nội thành có giao trong ngày không chị', 'phí ship tính theo cân hay đồng giá vậy chị',
    'em ở xa đặt hôm nay khi nào nhận được ạ', 'có giao cuối tuần không chị ơi']],
  [['chính hãng','hàng thật','tem','bảo hành','đổi trả'], [
    'hàng chính hãng có tem không chị', 'dùng không hợp có đổi được không ạ', 'bảo hành bao lâu vậy chị',
    'tem kiểm tra bằng cách nào vậy chị', 'đổi trả trong mấy ngày vậy chị',
    'hàng lỗi thì bên mình xử lý sao vậy chị']],
  [['dầu','mụn','lỗ chân lông','nhờn'], [
    'da dầu dùng có bị bí không chị', 'em hay lên mụn dùng được không ạ', 'dùng xong có nhờn rít không chị',
    'da dầu dùng buổi sáng có bóng mặt không chị', 'mụn ẩn dùng có đẩy lên không chị',
    'lỗ chân lông to dùng bao lâu thì đỡ vậy chị']],
  [['nám','sạm','tàn nhang','trắng','sáng da','thâm'], [
    'da em sạm dùng bao lâu thì sáng lên ạ', 'vết thâm có mờ được không chị', 'dùng có bị bắt nắng không chị ơi',
    'nám nhẹ dùng có cải thiện không chị', 'dùng ban ngày có cần chống nắng kỹ không chị',
    'bao lâu mới thấy da đều màu vậy chị']],
  [['combo','bộ','kết hợp','routine','thứ tự'], [
    'dùng chung với đồ em đang có được không chị', 'thứ tự bôi sao cho đúng vậy chị', 'mua combo có lợi hơn mua lẻ không ạ',
    'combo dùng được khoảng bao lâu vậy chị', 'người mới dùng cả combo luôn được không chị',
    'combo này hợp da nào nhất vậy chị', 'mua combo có được tặng thêm gì không chị']],
  [['tặng','quà','freeship','miễn phí'], [
    'quà tặng kèm còn không chị', 'mua hôm nay được tặng gì vậy ạ',
    'điều kiện nhận quà tặng kèm là gì vậy chị', 'mua một cái có được tặng kèm không chị',
    'quà tặng kèm còn bao nhiêu suất vậy chị', 'tặng kèm này dùng chung sao vậy chị',
    'mua combo mới được tặng hay mua lẻ cũng được ạ', 'quà tặng có đổi mẫu được không chị']],
];
const GENERIC = [
  'cái này dùng mấy hôm thì thấy đỡ vậy chị', 'em mới dùng lần đầu có khó không chị',
  'chị tư vấn giúp em với ạ', 'em mới vào live chị nói lại giúp em với',
  'dùng buổi sáng hay buổi tối tốt hơn vậy chị', 'một cái dùng được bao lâu vậy chị',
  'chị cho em hỏi thêm chút ạ', 'em đang phân vân quá chị khuyên em với',
  'ai dùng rồi cho em xin cảm nhận với ạ', 'chị ơi em hỏi cái này chút ạ',
  'em xem từ đầu giờ vẫn chưa rõ chị giải thích lại giúp em', 'dùng hằng ngày có sao không chị',
  'em mua cho mẹ dùng có hợp không chị', 'chị quay cận giúp em xem với ạ',
  'em đang cân nhắc giữa hai loại chị gợi ý giúp em', 'dùng bao lâu thì nên mua tiếp vậy chị',
  'em hỏi thêm về cách bảo quản với ạ', 'chị nói chậm lại đoạn vừa rồi giúp em với',
  'người mới bắt đầu nên dùng từ đâu trước chị', 'em dùng thử một thời gian rồi quay lại hỏi tiếp được không chị',
  'chị nhắc lại những điểm chính giúp em với ạ', 'em sợ dùng sai cách chị hướng dẫn kỹ giúp em',
  'có cần kiêng gì khi dùng không chị', 'em bận ít thời gian dùng có tiện không chị',
  'chị cho em xem phản hồi của khách trước với ạ', 'em chốt sau khi chị tư vấn kỹ hơn được không ạ',
];
const MEDIUM_EXTRA = [
  'kết cấu thấm nhanh không chị, em không thích bết dính', 'da em đang dùng treatment nhẹ, kết hợp được không ạ',
  'nồng độ này người mới dùng có ổn không chị', 'dùng lâu dài có cần ngưng giữa chừng không ạ',
];
function personaVariants(page) {
  const out = [];
  const profile = `${page?.personaProfile || ''} ${page?.personaNotes || ''}`.toLowerCase();
  if (hasPhrase(profile, ['da dầu','dầu nhờn'])) out.push('da em dầu lắm bôi có bóng mặt không chị');
  if (hasPhrase(profile, ['da khô'])) out.push('da em khô quanh năm dùng cái này đủ ẩm không chị');
  if (hasPhrase(profile, ['nhạy cảm'])) out.push('da em nhạy cảm dễ đỏ, chị tư vấn kỹ giúp em với ạ');
  if (hasPhrase(profile, ['mẹ bỉm','sau sinh','con nhỏ'])) out.push('em mới sinh xong dùng có an toàn không chị', 'mẹ bỉm ít thời gian dùng có nhanh gọn không chị');
  if (hasPhrase(profile, ['học sinh','sinh viên'])) out.push('em sinh viên ngân sách ít, mua một cái dùng lâu không chị');
  if (hasPhrase(profile, ['hỏi giá','so giá','tiết kiệm'])) out.push('chị so giá giúp em với chỗ khác được không ạ');
  if (hasPhrase(profile, ['mụn'])) out.push('mặt em đang mụn ẩn dùng có đẩy mụn không chị');
  if (hasPhrase(profile, ['nám','sạm'])) out.push('em bị sạm hai bên má dùng có cải thiện không chị');
  if (hasPhrase(profile, ['40','50','trung niên','lớn tuổi'])) out.push('tuổi em dùng còn kịp không chị ơi');
  return out;
}
// Trích thực thể/ý cụ thể host vừa nói để comment bám transcript, không rơi
// vào câu generic. Chỉ dùng cụm xuất hiện thật trong transcript (STT nhiễu
// thì hỏi lại đúng cụm đó, không tự sửa/bịa thành thông tin mới).
const ENTITY_STOP = new Set([
  'cái', 'em', 'nó', 'từ', 'đó', 'còn', 'nếu', 'ví', 'dụ', 'chị', 'anh', 'hôm', 'nay',
  'giá', 'da', 'mình', 'các', 'bạn', 'rồi', 'nha', 'nhé', 'ạ', 'ơi', 'là', 'thì',
  'và', 'của', 'cho', 'với', 'không', 'được', 'này', 'kia', 'đây', 'khi', 'sẽ', 'nhanh', 'tay',
  // Từ nối/hạt câu đứng đầu câu CC bị viết hoa không phải tên dịch vụ:
  // "Hoặc ... Dạ ..." từng sinh comment vô nghĩa "hoặc vs dạ khác nhau...".
  'hoặc', 'dạ', 'vậy', 'sao', 'mà', 'nhưng', 'khi', 'chỉ', 'đang', 'đã', 'có',
  'muốn', 'cần', 'làm', 'dùng', 'xem', 'nghe', 'nói', 'hỏi', 'biết', 'thấy',
  'về', 'ở', 'trên', 'trong', 'ngoài', 'mai', 'giờ', 'lúc', 'ấy', 'thế', 'nào',
  'gì', 'ai', 'đâu', 'bao', 'nhiêu', 'mấy', 'lắm', 'quá', 'rất', 'hơn', 'nhất',
  'cũng', 'vẫn', 'lại', 'đi', 'đến', 'tới', 'ra', 'vào', 'lên', 'xuống', 'qua',
  'theo', 'như', 'bằng', 'để', 'vì', 'nên', 'tại', 'bởi', 'hay', 'cùng', 'cả',
  'mỗi', 'mọi', 'từng', 'những', 'một', 'hai', 'ba', 'bốn', 'năm', 'sáu', 'bảy',
  'tám', 'chín', 'mười', 'shop', 'host', 'live', 'comment', 'inbox',
]);
const KNOWN_HOST_TERMS = [
  'rejuran healer', 'rejuran', 'healer', 'hido ludo', 'ludo', 'fuller', 'filler',
  'skin booster', 'skim putter', 'resilido', 'restylen', 'peel', 'makeup', 'combo', 'kem dưỡng', 'phun xăm',
];
const HOST_IDEA_PATTERNS = [
  /bù đắp(?:\s+\p{L}+){0,4}/iu,
  /chỉ định(?:\s+\p{L}+){0,3}/iu,
  /hốc mắt(?:\s+\p{L}+){0,3}/iu,
  /mắt thâm(?:\s+\p{L}+){0,2}/iu,
  /lỗ chân lông(?:\s+\p{L}+){0,2}/iu,
  /nếp nhăn(?:\s+\p{L}+){0,3}/iu,
  /căng bóng(?:\s+\p{L}+){0,3}/iu,
  /phục hồi(?:\s+\p{L}+){0,3}/iu,
  /giảm đau(?:\s+\p{L}+){0,2}/iu,
  /kiêng makeup(?:\s+\p{L}+){0,2}/iu,
  /nồng độ\s+PN(?:\s+\p{L}+){0,2}/iu,
  /chính hãng(?:\s+\p{L}+){0,2}/iu,
  /xỉn màu(?:\s+\p{L}+){0,2}/iu,
  /khác nhau/iu,
  /kem dưỡng(?:\s+\p{L}+){0,3}/iu,
  /bước\s+\p{L}+(?:\s+\p{L}+){0,3}\s+cuối(?:\s+cùng)?/iu,
  /phun xăm(?:\s+\p{L}+){0,3}/iu,
  /liệu trình/iu,
  /ưu đãi/iu,
];
function cleanEntity(v) {
  return String(v || '').replace(/[“”"']/g, '').replace(/\s+/g, ' ')
    .replace(/^(?:là|thì|và|của|cho|với|em này|này)\s+/iu, '')
    .replace(/\s+(?:là|thì|và|của|cho|với|ạ|nha|nhé)$/iu, '').trim();
}
function extractHostEntities(text) {
  const raw = canonicalizeServiceTerms(String(text || '').replace(/\s+/g, ' ').trim());
  const found = [];
  const add = v => {
    const e = cleanEntity(v);
    if (!e || e.length < 2) return;
    const key = stripDiacritics(e.toLowerCase());
    if (!found.some(x => stripDiacritics(x.toLowerCase()) === key)) found.push(e);
  };
  // Cụm thuật ngữ/tên đã biết xuất hiện nguyên văn (không phân biệt hoa thường).
  for (const term of KNOWN_HOST_TERMS) {
    const m = raw.match(new RegExp(`(?<![\\p{L}\\p{M}])${escRe(term)}(?![\\p{L}\\p{M}])`, 'iu'));
    if (m) add(m[0]);
  }
  // Viết tắt dạng H.I. / PN / HA và chuỗi tên riêng viết hoa.
  for (const m of raw.matchAll(/(?<![\p{L}\p{M}])(?:\p{Lu}\.){2,}|(?<![\p{L}\p{M}])\p{Lu}{2,}(?![\p{L}\p{M}])/gu)) add(m[0]);
  for (const m of raw.matchAll(/(?<![\p{L}\p{M}])\p{Lu}\p{Ll}+(?:\s+\p{Lu}\p{Ll}+){0,3}(?![\p{L}\p{M}])/gu)) {
    const words = m[0].split(/\s+/);
    if (words.length === 1 && ENTITY_STOP.has(words[0].toLowerCase())) continue;
    if (words.every(w => ENTITY_STOP.has(w.toLowerCase()))) continue;
    add(m[0]);
  }
  // Ý/cụm danh từ cụ thể trong lời host.
  for (const re of HOST_IDEA_PATTERNS) {
    const m = raw.match(re);
    if (m) add(m[0]);
  }
  return found.filter((e, i) => !found.some((other, j) => j !== i
    && stripDiacritics(other.toLowerCase()).includes(stripDiacritics(e.toLowerCase()))
    && other.length > e.length)).slice(0, 8);
}
function hostSpecificComments(text) {
  const entities = extractHostEntities(text);
  const t = String(text || '').toLowerCase();
  const out = [];
  const allProper = entities.filter(e => !/^(bù đắp|chỉ định|khác nhau|ưu đãi|deal|combo)/iu.test(e));
  const strongProper = allProper.filter(e => e.includes(' ') || e.includes('.')
    || KNOWN_HOST_TERMS.some(term => stripDiacritics(term) === stripDiacritics(e.toLowerCase())));
  const proper = strongProper.length ? strongProper : allProper;
  if (proper.length >= 2) {
    const [a, b] = proper;
    out.push(
      `${a} với ${b} khác nhau sao vậy chị`,
      `${a} hợp trường hợp nào hơn ${b} vậy chị`,
      `em phân vân ${a} với ${b}, chị tư vấn giúp em với ạ`,
      `chị so sánh ${a} với ${b} giúp em với ạ`,
    );
  }
  for (const e of proper.slice(0, 3)) {
    out.push(
      `${e} hợp với trường hợp nào vậy chị`,
      `chị nói lại về ${e} giúp em với ạ`,
      `${e} dùng sao cho đúng vậy chị`,
      `em sợ đau, làm ${e} cảm giác sao vậy chị`,
      `${e} làm mấy buổi thì thấy rõ vậy chị`,
      `sau ${e} có kiêng gì nhiều không chị`,
      `trước khi làm ${e} em cần chuẩn bị gì vậy chị`,
      `${e} bao lâu thì làm lại vậy chị`,
      `deal ${e} hôm nay giữ được bao lâu vậy chị`,
      `dặm lại ${e} có mất phí không chị`,
      `${e} có bảo hành không vậy chị`,
      `xin review người từng làm ${e} với chị`,
      `em mới làm ${e} mấy hôm, đang chờ ổn định mà hồi hộp ghê`,
      `trước em làm chỗ khác chưa ưng, đang ngó ${e} bên mình nè chị`,
    );
    if (/phun xăm|mày|môi/iu.test(t)) out.push(
      `mày em thưa với bị trổ đỏ, làm ${e} có sửa được không chị`,
      `môi em khô tróc vảy quanh năm, ${e} lên màu có đều không chị`,
      `em sợ đậm quá, ${e} làm tự nhiên không cần kẻ được không chị`,
      `em muốn màu đỏ cam đất nhẹ, ${e} có màu đó không chị`,
      `${e} bao lâu thì bong với lên màu vậy chị`,
      `em sợ sưng, làm ${e} xong chăm sóc sao vậy chị`,
    );
    if (/mụn|da dầu|lỗ chân lông/iu.test(t)) out.push(
      `da em hay lên mụn ẩn, ${e} làm được không chị`,
      `con trai em mụn dậy thì, ${e} có hợp không chị`,
    );
    if (/kem dưỡng|khô|bong/iu.test(t)) out.push(
      `da em khô bong nhẹ, kẹp ${e} ở cuối có rát không chị`,
      `môi em khô tróc vảy quanh năm, ${e} dùng sáng tối luôn được không chị`,
    );
  }
  if (/da|căng bóng|phục hồi|peel|rejuran|healer/iu.test(t))
    out.push('da chị đẹp vậy làm sao được vậy chị');
  if (/bù đắp/iu.test(t)) out.push(
    'bù đắp mô là sao vậy chị, em chưa hiểu chỗ này',
    'chị giải thích lại chỗ bù đắp mô giúp em với ạ',
  );
  if (/chỉ định/iu.test(t)) out.push(
    'chỉ định khác nhau là mình chọn theo tình trạng nào vậy chị',
    'chị nói rõ phần chỉ định khác nhau giúp em với ạ',
  );
  // Đã có thực thể rõ (vd restylen) thì không lấy thêm tên riêng một từ chưa
  // chắc chắn do STT nhiễu (vd Tam có thể là "tặng kèm") làm thực thể riêng.
  const ideaEntities = entities.filter(x => !proper.includes(x)
    && !/^(bù đắp|chỉ định|khác nhau)/iu.test(x)
    && !(strongProper.length && /^\p{Lu}\p{Ll}+$/u.test(x)));
  for (const e of ideaEntities.slice(0, 3)) {
    out.push(`chị giải thích lại chỗ ${e} giúp em với ạ`, `${e} là sao vậy chị`, `em chưa rõ chỗ ${e}, mình áp dụng trường hợp nào vậy chị`);
  }
  return [...new Set(out)];
}
/* CTA vận hành live không phải chủ đề để hỏi. Persona hiểu biết thấp về
   dịch vụ/sản phẩm/quy trình/giá/điều kiện, không phải không biết thao tác
   inbox/comment/hỗ trợ. Transcript chỉ CTA + không có ngữ cảnh cụ thể thì
   SKIP; có ngữ cảnh dịch vụ gần đây thì hỏi đúng dịch vụ đó. */
const CTA_PATTERNS = [
  /\b(?:inbox|ib|nhan tin|comment|cmt|binh luan|tha tim|chia se|share|follow|theo doi)\b/,
  /\b(?:con|co)\s+(?:thac mac|cau hoi)\s+gi\s+(?:khong|nua|vay|sao)\b/,
  /\bcan\s+(?:tu van|ho tro)(?:\s+them)?\b/,
  /\b(?:tu van|ho tro)\s+them\b/,
  /\bnhanh tay\b.*\b(?:dang ky|dang ki|chot|dat hang|inbox|comment)\b/,
  /\b(?:dang ky|dang ki|chot don|dat hang|len don)\b/,
  /\b(?:vao|o lai|xem)\s+(?:phien\s+)?live\b/,
  /\b(?:ai|chi nao|ban nao|moi nguoi)\b.*\b(?:can|muon)\b.*\b(?:tu van|ho tro|inbox|comment)\b/,
];
const CONTENT_PATTERNS = [
  /\b(?:gia|uu dai|giam|khuyen mai|sale|voucher|ma giam|tang kem|qua tang|combo|freeship|mien phi)\b/,
  /\b(?:dieu kien|ap dung|doi tuong|truong hop|chi dinh|chong chi dinh|hop voi|hop da|khong hop)\b/,
  /\b(?:buoi|lieu trinh|quy trinh|cac buoc|buoc|thoi gian|bao lau|may ngay|may tuan|ket qua|hieu qua|thay ro)\b/,
  /\b(?:dau|buot|rat|xot|kieng|nghi duong|phuc hoi|tac dung phu|kich ung|do da|bong da)\b/,
  /\b(?:kem duong|serum|sua rua mat|chong nang|mat na|toner|tay trang|son|phan|nen)\b/,
  /\b(?:peel|laser|tiem|phun xam|tri mun|tri nam|nang co|tre hoa|cang bong|skin booster|filler|botox|meso)\b/,
  /\b(?:da kho|da dau|da mun|da nam|da nhay cam|lo chan long|nep nhan|tham|sam|tan nhang|mun an|mun viem)\b/,
  /\b(?:cach dung|su dung|boi|thoa|uong|an sang|an toi|truoc khi|sau khi|ket hop|routine|thu tu)\b/,
  /\b(?:khac nhau|so sanh|nen chon|phan van|tot hon|manh hon|nhe hon)\b/,
  /\b(?:chinh hang|bao hanh|doi tra|ship|giao hang|van chuyen|cod|thanh toan|tra gop)\b/,
  /\b\d+(?:[.,]\d+)?\s*(?:%|k|nghin|trieu|dong|buoi|ngay|tuan|thang|ml|g)\b/,
];
const CTA_ENTITY_KEYS = new Set([
  'inbox', 'comment', 'live', 'tu van', 'ho tro', 'thac mac', 'nhanh tay',
  'dang ky', 'dang ki', 'chot don', 'dat hang', 'tha tim', 'chia se',
]);
function contentEntities(text) {
  return extractHostEntities(text).filter(e => {
    const key = textKey(e);
    return key && !CTA_ENTITY_KEYS.has(key)
      && !/^(?:inbox|comment|live|tu van|ho tro)\b/.test(key);
  });
}
function transcriptContentSignals(text) {
  const key = textKey(text);
  const entities = contentEntities(text);
  const patterns = CONTENT_PATTERNS.filter(re => re.test(key));
  const topicHits = TOPICS.filter(([phrases]) => hasPhrase(String(text || '').toLowerCase(), phrases));
  return { key, entities, patterns, topicHits,
    hasContent: entities.length > 0 || patterns.length > 0 || topicHits.length > 0 };
}
function analyzeHostTranscript(text, recentTranscripts = []) {
  const key = textKey(text);
  const hasCta = CTA_PATTERNS.some(re => re.test(key));
  const signals = transcriptContentSignals(text);
  const ctaOnly = hasCta && !signals.hasContent;
  let contextText = '';
  if (ctaOnly) {
    for (const recent of recentTranscripts || []) {
      const recentKey = textKey(recent);
      if (!recentKey || recentKey === key) continue;
      const recentSignals = transcriptContentSignals(recent);
      const recentCtaOnly = CTA_PATTERNS.some(re => re.test(recentKey)) && !recentSignals.hasContent;
      if (recentSignals.hasContent && !recentCtaOnly) { contextText = String(recent); break; }
    }
  }
  return {
    hasCta,
    hasContent: signals.hasContent,
    ctaOnly,
    contextText,
    shouldSkip: ctaOnly && !contextText,
    effectiveText: contextText ? `${contextText}\n${text}` : String(text || ''),
    entities: signals.entities,
  };
}
const isCtaOnlyTranscript = (text, recentTranscripts = []) =>
  analyzeHostTranscript(text, recentTranscripts).ctaOnly;
function isCtaNonsenseComment(text) {
  const key = ` ${textKey(text)} `;
  const cta = '(?:inbox|ib|nhan tin|comment|cmt|binh luan|tha tim|chia se|share|follow|theo doi)';
  const support = '(?:ho tro|tu van)';
  const patterns = [
    new RegExp(`\\b(?:co\\s+)?can\\s+${cta}(?:\\s+${support})?(?:\\s+them)?\\b`),
    new RegExp(`\\b${cta}\\s+(?:${support}\\s+)?(?:la sao|sao vay|sao|nhu nao|the nao|o dau|cho nao|lam sao)\\b`),
    new RegExp(`\\b(?:cach|lam sao de|sao de)\\s+${cta}\\b`),
    new RegExp(`\\b(?:co\\s+)?can\\s+${support}(?:\\s+them)?\\s+(?:khong|la sao|sao vay|sao|nhu nao|the nao)\\b`),
    new RegExp(`\\b${support}\\s+(?:la sao|sao vay|sao|nhu nao|the nao)\\b`),
    /\b(?:con\s+)?thac mac\s+gi\s+(?:khong|vay|sao|nua)\b/,
    /\b(?:co\s+)?can\s+(?:dang ky|dang ki|chot don|dat hang)\s+(?:khong|la sao|sao|nhu nao|the nao)\b/,
  ];
  return patterns.some(re => re.test(key));
}
const HOST_POOL_CACHE = new Map();
function hostComments(text, page, recentKeys = new Set(), recentTranscripts = []) {
  const analysis = analyzeHostTranscript(text, recentTranscripts);
  if (analysis.shouldSkip) return [];
  const effectiveText = analysis.effectiveText;
  const style = pagePersonaStyle(page);
  const cacheKey = [effectiveText, page?.id || '', page?.graphId || '', page?.username || '',
    style.id, style.typing, page?.personaKnowledge || '', page?.personaSpelling || '',
    page?.personaProfile || '', page?.personaNotes || ''].join('|');
  const cached = HOST_POOL_CACHE.get(cacheKey);
  if (cached) {
    const fresh = cached.filter(v => !recentKeys.has(textKey(v)));
    const stale = cached.filter(v => recentKeys.has(textKey(v)));
    return [...fresh, ...stale];
  }
  const t = String(effectiveText || '').toLowerCase();
  const specific = hostSpecificComments(effectiveText);
  let pool = [];
  const strongSpecific = contentEntities(effectiveText).some(e =>
    KNOWN_HOST_TERMS.some(term => textKey(term) === textKey(e))
    || /^(?:bù đắp|chỉ định|hốc mắt|mắt thâm|lỗ chân lông|nếp nhăn|căng bóng|phục hồi|giảm đau|kiêng makeup|nồng độ|chính hãng|xỉn màu|kem dưỡng|bước\b.*\bcuối|phun xăm|liệu trình)/iu.test(e)
    || /^(?:\p{Lu}\.){2,}$/u.test(e)
    || (/^\p{Lu}\p{Ll}+(?:\s+\p{Lu}\p{Ll}+)+$/u.test(e) && !ENTITY_STOP.has(e.split(/\s+/)[0].toLowerCase())));
  if (specific.length && strongSpecific) {
    // Transcript có thực thể/ý rõ: chỉ hỏi bám ý đó, tuyệt đối không generic.
    pool = [...specific];
  } else {
    pool.push(...specific);
    for (const [phrases, variants] of TOPICS) if (hasPhrase(t, phrases)) pool.push(...variants);
    // Không có thực thể/chủ đề rõ thì trả rỗng để genQueue SKIP, tuyệt đối
    // không fallback câu generic lạc lời host.
    if (!pool.length) return [];
    // Mẫu xoay ý định vòng đời dịch vụ: host chỉ nói giá/ưu đãi vẫn có ý
    // khác để hỏi, không dồn hỏi giá và pool không cạn khi trần giá đầy.
    const svc = (extractHostEntities(effectiveText).find(e => !/ưu đãi|deal|combo/i.test(e)) || 'dịch vụ này').toLowerCase();
    pool.push(
      `làm ${svc} xong kiêng nắng mấy ngày vậy chị`, `sau ${svc} chăm sóc ở nhà sao vậy chị`,
      `làm ${svc} mấy buổi thì thấy rõ vậy chị`, `${svc} bao lâu thì làm lại được vậy chị`,
      `e ở tỉnh xa lên làm ${svc} có hỗ trợ lịch cuối tuần không chị`,
      `chi nhánh làm ${svc} ở đâu vậy chị`, `đặt lịch ${svc} cuối tuần còn suất không chị`,
      `e muốn hẹn ${svc} tuần sau được không chị`, `quy trình ${svc} gồm mấy bước vậy chị`,
      `trước khi làm ${svc} cần chuẩn bị gì vậy chị`, `làm ${svc} có đau hay sưng không chị`,
      `da e nhạy cảm làm ${svc} có rát không chị`, `${svc} hợp trường hợp nào vậy chị`,
      `da e hay mẩn đỏ làm ${svc} được không chị`, `ai làm ${svc} rồi cho e xin cảm nhận với chị`,
      `bạn e làm ${svc} khen lắm, e đang ngó theo nè chị`,
      `${svc} dặm lại có được bảo hành không chị`, `làm ${svc} xong bao lâu makeup được vậy chị`,
    );
    if (page?.personaKnowledge === 'medium') pool.push(...MEDIUM_EXTRA);
    pool.push(...personaVariants(page));
  }
  // Biến thể tổ hợp mở đầu/kết thúc: pool đủ lớn cho live 3-4 tiếng, không cạn sau ~10 câu
  const bases = [...pool];
  const selfForm = { e: 'em', c: 'chị', cj: 'chị', a: 'anh', mk: 'mình' }[style.self] || style.self;
  const openings = [
    `${selfForm} mới vào live, `, `${selfForm} sợ đau lắm, `, `${selfForm} muốn tự nhiên thôi, `,
    `${selfForm} bận ít thời gian, `, `${selfForm} mới làm lần đầu, `, `${selfForm} ở tỉnh xa, `,
    `${selfForm} da yếu sẵn, `, `${selfForm} sợ sưng, `, 'mới xem live này, ',
    'đang phân vân nè, ', 'nghe host nói nãy giờ, ', 'nghe đoạn này, ',
    'da nhạy cảm, ', 'muốn làm nhẹ nhàng, ', 'sợ đậm quá, ', 'muốn tự nhiên không cần kẻ, ',
  ];
  bases.forEach((b, i) => {
    if (!/^chị(\s|$)/.test(b)) pool.push('chị ơi ' + b);
    pool.push(b + (/ạ$/.test(b) ? ' em cảm ơn chị' : ' ạ em cảm ơn chị'));
    if (!/chị$/.test(b)) pool.push(b + (/ạ$/.test(b) ? ' chị nhé' : ' ạ chị nhé'));
    if (!/^(dạ|chị)(\s|$)/.test(b)) pool.push('dạ ' + b);
    if (!/^(em|anh|da em|môi em|mày em|con trai|trước em)/iu.test(b)) {
      for (const offset of [0, 2, 5, 8, 11, 14, 17]) pool.push(openings[(i + offset) % openings.length] + b);
    pool.push(b + ' host nói rõ hơn chút được không ạ');
    pool.push(b + ' nghe vậy cũng yên tâm hơn nè');
    }
  });
  const seenIntent = new Set();
  pool = [...new Set(pool)].filter(v => {
    if (isCtaNonsenseComment(v)) return false;
    const intent = [...new Set(commentIntentTokens(v))].sort().join(' ');
    if (seenIntent.has(intent)) return false;
    seenIntent.add(intent);
    return true;
  });
  const normalizedPool = [...new Set(pool.map(v => normalize(v, null, page, { templateVoice: true })))]
    .filter(v => !pronounRoleError(v, page));
  if (HOST_POOL_CACHE.size >= 24) HOST_POOL_CACHE.delete(HOST_POOL_CACHE.keys().next().value);
  HOST_POOL_CACHE.set(cacheKey, normalizedPool);
  const fresh = normalizedPool.filter(v => !recentKeys.has(textKey(v)));
  const stale = normalizedPool.filter(v => recentKeys.has(textKey(v)));
  return [...fresh, ...stale];
}
// Số comment cho một transcript: rỗng/thưa/[SKIP] = 0; có nội dung ngắn/ít ý
// = 1; dài/nhiều ý = 2. Trần cấu hình chỉ được 1 hoặc 2.
function transcriptCommentCount(text, ceiling = MAX_COMMENTS_PER_TRANSCRIPT, recentTranscripts = []) {
  const analysis = analyzeHostTranscript(text, recentTranscripts);
  if (analysis.shouldSkip) return 0;
  if (analysis.ctaOnly && analysis.contextText) return 1;
  const t = String(text || '').trim();
  const words = t.split(/\s+/).filter(Boolean);
  if (!t || /^\[?skip\]?$/i.test(t) || words.length < 3) return 0;
  const max = clampCommentLimit(ceiling);
  if (max === 1) return 1;
  const clauses = t.split(/[.!?;:\n]+|\s+-\s+/).map(x => x.trim()).filter(x => x.split(/\s+/).length >= 3);
  const topicHits = TOPICS.filter(([phrases]) => hasPhrase(t.toLowerCase(), phrases)).length;
  const entities = extractHostEntities(t);
  const longOrManyIdeas = words.length >= 28 || clauses.length >= 3 || topicHits >= 2
    || entities.length >= 2 || (words.length >= 20 && (topicHits >= 1 || entities.length >= 1));
  return longOrManyIdeas ? 2 : 1;
}

/* ---------- Gemini AI sinh comment theo host ---------- */
const GENERIC_COMMENT_RE = /(?:^|\b)(?:e|em)\s+hỏi\s+chút\b|(?:c|cj|chị)\s+(?:ơi\s+)?(?:e|em)\s+hỏi\s+cái\s+này\b|hỏi\s+thêm\s+chút\b|cho\s+(?:e|em)\s+hỏi\s+thêm\b|tư\s+vấn\s+giúp\s+(?:e|em)\s+với\s+ạ\.?$/iu;
const CHEMICAL_RE = /\b(?:collagen|elastin|peptide|retinol|niacinamide|hyaluronic|polynucleotide|PN)\b/iu;
function significantWords(text) {
  const stop = new Set(['chi', 'anh', 'em', 'cai', 'nay', 'kia', 'do', 'day', 'la', 'thi', 'va', 'cua', 'cho', 'voi', 'khong', 'duoc', 'roi', 'nha', 'nhe', 'oi', 'minh', 'cac', 'ban', 'khi', 'se', 'co', 'mot', 'hai', 'vay', 'sao', 'gi', 'nao', 'giup', 'hoi', 'can', 'them', 'inbox', 'comment', 'cmt', 'binh', 'luan', 'nhan', 'tin', 'ho', 'tro', 'tu', 'van', 'tha', 'tim', 'chia', 'se', 'share', 'follow', 'live']);
  return new Set(textKey(text).split(/\s+/).filter(w => w.length >= 3 && !stop.has(w)));
}

/* ---------- QC comment trước hàng đợi/gửi ----------
   Chấm 100 điểm: bám host 20, ý cụ thể 20, đúng một ý 10, xưng hô 10,
   teencode 10, không trùng 10, có nghĩa 10, vai khách/CTA 10.
   Dưới 70 hoặc dính lỗi cứng (vô nghĩa, mơ hồ, lộn vai, CTA tào lao,
   trùng ý) thì không vào pending; AI được sửa tối đa 1 lần qua repair. */
const QC_THRESHOLD = 70;
const QC_CONCRETE_RE = /\b(?:gia|uu dai|giam|khuyen mai|combo|voucher|ship|freeship|chinh hang|bao hanh|doi tra|dam lai|dat lich|giu deal|giu gia|con suat|review|feedback|rejuran|healer|filler|botox|meso|peel|laser|skin booster|phun xam|tri mun|tri nam|nang co|tre hoa|cang bong|kem duong|serum|chong nang|mat na|toner|son|phan|nen|da kho|da dau|da mun|da nam|da nhay cam|lo chan long|nep nhan|tham|sam|tan nhang|mun an|mun viem|may|moi|toc|rang|long|nach|bikini|dau|buot|rat|xot|sung|kieng|phuc hoi|bong|len mau|bao lau|may buoi|may ngay|may tuan|chuan bi|truoc khi|sau khi|sau lam|cham soc|makeup|rua mat|ket qua|hieu qua|hop da|hop voi|truong hop|chi dinh|dieu kien|ap dung|tra gop|hoc sinh|sinh vien|me bim|sau sinh|con trai|day thi|tro do|thua|kho troc|vay|tu nhien|dam qua|mau do|do cam|gia bao|bao nhieu|nhieu tien|mat phi|phi dam)\b/;
const QC_VAGUE_RE = /\b(?:cai nay|cai do|no|the nay|the do|vay thoi|hoac|da|khac nhau|la sao|sao vay|the nao|nhu nao)\b/g;
const QC_STOP_TOKENS = new Set(['hoac','da','vay','sao','chi','em','anh','minh','ban','shop','host','cai','nay','do','kia','la','thi','va','voi','cho','cua','khong','duoc','roi','nha','ne','oi','a','ak','v','z','b','c','cj','e','mk','m','vs','khac','nhau','gi','nao','the','nhu','co','can','muon','hoi','them','chut','giup','tu','van','ho','tro','inbox','comment','cmt','live','de','ma','nhung','neu','khi','con','chi','dang','se','da','lam','dung','xem','nghe','noi','biet','thay','ve','o','tren','trong','ngoai','hom','nay','mai','gio','luc','ay','bao','nhieu','may','lam','qua','rat','hon','nhat','cung','van','lai','di','den','toi','ra','vao','len','xuong','qua','theo','nhu','bang','tu','vi','nen','tai','boi','hay','cung','ca','moi','tung','nhung','cac','mot','hai','ba','bon','nam','sau','bay','tam','chin','muoi']);
function qcConcreteTokens(text) {
  return [...new Set(textKey(text).split(/\s+/).filter(w =>
    w.length >= 3 && !QC_STOP_TOKENS.has(w) && !/^\d+$/.test(w)))];
}
function qcComparisonError(text) {
  const key = ` ${textKey(text)} `;
  const m = key.match(/\b(.+?)\s+(?:vs|voi)\s+(.+?)\s+khac nhau\b/);
  if (!m) return '';
  const sideConcrete = side => qcConcreteTokens(side)
    .filter(w => !['khac','nhau','sao','vay','the','nao'].includes(w));
  const left = sideConcrete(m[1]), right = sideConcrete(m[2]);
  if (!left.length || !right.length)
    return 'so sánh mơ hồ: hai vế “khác nhau” không phải dịch vụ/sản phẩm cụ thể';
  return '';
}
const QC_TRANSCRIPT_CACHE = new Map();
function qcTranscriptContext(transcript, recentTranscripts = []) {
  const key = String(transcript || '') + '\n@@\n' + (recentTranscripts || []).join('\n');
  let ctx = QC_TRANSCRIPT_CACHE.get(key);
  if (!ctx) {
    const analysis = analyzeHostTranscript(String(transcript || ''), recentTranscripts);
    const effective = analysis.effectiveText || key;
    ctx = { effective, entities: contentEntities(effective), transcriptWords: significantWords(effective) };
    if (QC_TRANSCRIPT_CACHE.size >= 32) QC_TRANSCRIPT_CACHE.delete(QC_TRANSCRIPT_CACHE.keys().next().value);
    QC_TRANSCRIPT_CACHE.set(key, ctx);
  }
  return ctx;
}
function qcComment(text, { transcript = '', recentTranscripts = [], recentComments = [], page = null, source = 'host' } = {}) {
  // 28/12/2026 chị chốt: bỏ chấm điểm QC. Chỉ giữ luật cứng: bỏ thuật ngữ
  // STT sai ("8 trắng"), đa dạng cấu trúc/ý định, trần hỏi giá 1/5.
  recentComments = recentComments.slice(-60);
  const raw = String(text || '').trim().replace(/\s+/g, ' ');
  const hard = [];
  const { effective } = qcTranscriptContext(transcript || '', recentTranscripts);
  const intent = commentAspect(raw);
  if (!raw.endsWith('.') || raw.endsWith('..')) hard.push('comment phải kết thúc bằng đúng một dấu chấm cuối câu');
  const termError = strangeServiceTermError(raw, effective);
  if (termError) hard.push(termError);
  const intentError = intentGateError(raw, recentComments);
  if (intentError) hard.push(intentError);
  if (isRecentDuplicateText(raw, recentComments))
    hard.push('trùng/gần trùng cấu trúc hoặc ý comment gần đây');
  const pass = hard.length === 0;
  return {
    score: pass ? 100 : 0, threshold: QC_THRESHOLD, pass,
    checks: {}, intent,
    reasons: pass ? [`ý định ${INTENT_LABELS[intent] || intent}`] : [...new Set(hard)].slice(0, 5),
    blockedReasons: [...new Set(hard)],
    at: now(),
  };
}
function validateAiComments(raw, { text, count, recentKeys = new Set(), recentComments = [], recentTranscripts = [], st = null, page = null } = {}) {
  const list = Array.isArray(raw) ? raw : Array.isArray(raw?.comments) ? raw.comments : null;
  if (!list) return { ok: false, error: 'output không phải JSON {comments:[...]}' };
  const analysis = analyzeHostTranscript(text, recentTranscripts);
  const hasFocus = !!activeServiceFocus(st);
  if (list.length === 0 && analysis.shouldSkip && !hasFocus)
    return { ok: true, comments: [], skipped: true, skipReason: 'cta-only' };
  if (list.length !== count) return { ok: false, error: `cần đúng ${count} comment, nhận ${list.length}` };
  if (analysis.shouldSkip && !hasFocus)
    return { ok: false, error: 'transcript chỉ là CTA vận hành, phải SKIP thay vì sinh comment' };
  const effectiveText = analysis.effectiveText;
  const entities = contentEntities(effectiveText);
  const transcriptWords = significantWords(effectiveText);
  const seen = new Set();
  const comments = [];
  const qcs = [];
  for (const rawComment of list) {
    const original = String(rawComment || '').trim().replace(/\s+/g, ' ');
    if (!original || original.length > 220) return { ok: false, error: 'comment rỗng/quá dài' };
    if (GENERIC_COMMENT_RE.test(original)) return { ok: false, error: 'comment generic' };
    if (isCtaNonsenseComment(original))
      return { ok: false, error: 'comment hỏi tào lao về thao tác inbox/comment/hỗ trợ ai cũng biết' };
    if (isEmptyPraiseOrSarcasm(original))
      return { ok: false, error: 'comment khen rỗng hoặc mỉa mai, không có ý dịch vụ cụ thể' };
    if (commentAspect(original) === 'host-beauty'
      && [...comments, ...recentComments].some(old => commentAspect(old) === 'host-beauty'))
      return { ok: false, error: 'câu hỏi da đẹp như host chỉ chen khoảng 1 lần/lô' };
    const termError = strangeServiceTermError(original, effectiveText + ' ' + activeServiceFocusList(st).map(f => f.name).join(' '));
    if (termError) return { ok: false, error: termError };
    const intentError = intentGateError(original, [...recentComments, ...comments]);
    if (intentError)
      return { ok: false, error: `${intentError}. Ưu tiên ý: ${suggestedIntents([...recentComments, ...comments])}` };
    if (/(?:chắc chắn|100%|cam kết khỏi|hết hẳn|đẹp ngay|không đau chút nào)/iu.test(original))
      return { ok: false, error: 'comment trải nghiệm bịa cam kết/kết quả chắc chắn' };
    if (CHEMICAL_RE.test(original)) return { ok: false, error: 'comment chứa thuật ngữ hoá học' };
    if (/(?:cam kết|chính hãng\s*100%|\d+\s*(?:%|k|nghìn|triệu|đồng))/iu.test(original)
      && !/(?:cam kết|chính hãng|\d)/iu.test(String(effectiveText || '')))
      return { ok: false, error: 'comment bịa giá/cam kết ngoài transcript' };
    const roleError = pronounRoleError(original, page);
    if (roleError) return { ok: false, error: roleError };
    const normalized = normalize(original, st, page, { contextText: effectiveText });
    const normalizedRoleError = pronounRoleError(normalized, page);
    if (normalizedRoleError) return { ok: false, error: normalizedRoleError };
    const forceLowercase = page?.personaSpelling !== 'correct'
      && (page?.personaSpelling === 'natural' || st?.lowercaseStart !== false);
    if (forceLowercase && /\p{Lu}/u.test(normalized))
      return { ok: false, error: 'comment còn chữ hoa ở persona sai/thiếu dấu' };
    if (!normalized.endsWith('.') || normalized.endsWith('..'))
      return { ok: false, error: 'comment thiếu dấu chấm cuối' };
    if (normalized.split(/\s+/).filter(Boolean).length > 28)
      return { ok: false, error: 'comment quá dài, phải ngắn như khách gõ nhanh' };
    if (page?.personaSpelling !== 'correct' && !hasTeencode(normalized))
      return { ok: false, error: 'comment thiếu viết tắt/teencode nhẹ' };
    if (page?.personaSpelling !== 'correct' && teencodeDensity(normalized).tooDense)
      return { ok: false, error: 'comment teencode quá dày/khó đọc, chỉ giữ khoảng 1–3 viết tắt nhẹ và viết phần còn lại gần đúng chính tả' };
    const key = textKey(normalized);
    if (!key || seen.has(key) || recentKeys.has(key)
      || isRecentDuplicateText(normalized, [...recentComments, ...comments]))
      return { ok: false, error: 'comment trùng hoặc gần trùng ý gần đây' };
    const commentWords = significantWords(normalized);
    const overlap = [...commentWords].filter(w => transcriptWords.has(w));
    const entityHit = entities.some(e => {
      const ew = significantWords(e);
      return ew.size && [...ew].some(w => commentWords.has(w));
    });
    if (entities.length && !entityHit && overlap.length < 2)
      return { ok: false, error: 'comment không bám thực thể/ý transcript' };
    if (!entities.length && overlap.length < 1)
      return { ok: false, error: 'comment không liên quan transcript' };
    const qc = qcComment(normalized, {
      transcript: effectiveText, page, source: 'ai-host',
      recentComments: [...recentComments, ...comments],
    });
    if (!qc.pass)
      return { ok: false, error: `Luật cứng chặn comment: ${qc.reasons.join('; ')}`, qc };
    seen.add(key);
    comments.push(normalized);
    qcs.push(qc);
  }
  return { ok: true, comments, qcs };
}
function serviceFocusComments(st, page = null, text = '', recentComments = []) {
  const f = pickServiceFocus(st, text, recentComments);
  if (!f) return [];
  const svc = f.name.toLowerCase();
  const samples = f.sampleQuestions.split(/\n+/).map(x => x.trim()).filter(x => x && commentAspect(x) !== 'price');
  return [...samples,
    `làm ${svc} có đau hay sưng nhiều không chị`,
    `quy trình ${svc} gồm mấy bước vậy chị`,
    `trước khi làm ${svc} cần chuẩn bị gì vậy chị`,
    `làm ${svc} bao lâu thì thấy kết quả rõ vậy chị`,
    `${svc} hợp trường hợp nào nhất vậy chị`,
    `ai làm ${svc} rồi cho e xin cảm nhận thật với chị`,
    `sau ${svc} kiêng gì và chăm sóc sao vậy chị`,
    `đặt lịch ${svc} cuối tuần còn suất không chị`,
    `làm ${svc} mấy buổi thì ổn vậy chị`,
    `da nhạy cảm làm ${svc} có rát không chị`,
  ];
}
function buildGeminiPrompt({ text, count, recentTranscripts = [], recentComments = [], pages = [], page = null, bank = [], repairError = '', previous = '', serviceFocus = null, serviceFocusList = null, selectedServiceFocus = null, customPrompt = '' }) {
  const selectedPages = page ? [page] : pages.filter(p => p.enabled).slice(0, 8);
  const correctSpelling = selectedPages.length > 0
    && selectedPages.every(p => p.personaSpelling === 'correct');
  const personas = selectedPages.map(p => {
    const style = pagePersonaStyle(p);
    return `- giọng cố định của Page: ${style.label}; xưng “${style.self}”, gọi host “${style.host}”; kiểu gõ cố định ${style.typing} (${style.typing === 'light' ? 'gần đúng chính tả, có ạ, khoảng 1 viết tắt nhẹ' : style.typing === 'heavy' ? 'tắt vừa khoảng 2–3 viết tắt, chỉ thỉnh thoảng mới tắt hơn, vẫn dễ đọc' : 'tắt nhẹ khoảng 1–2 viết tắt, phần còn lại gần đúng chính tả'}); hiểu biết ${p.personaKnowledge === 'medium' ? 'trung' : 'thấp'} về dịch vụ${p.personaProfile ? ', hồ sơ: ' + String(p.personaProfile).slice(0, 120) : ''}${p.personaNotes ? ', lưu ý: ' + String(p.personaNotes).slice(0, 120) : ''}`;
  }).join('\n');
  const focusList = normalizeServiceFocusList(serviceFocusList, serviceFocus).filter(f => f.enabled);
  const focus = selectedServiceFocus?.name ? normalizeServiceFocus(selectedServiceFocus)
    : focusList.find(f => f.isPrimary) || focusList[0] || (serviceFocus?.name ? normalizeServiceFocus(serviceFocus) : null);
  const totalWeight = focusList.reduce((a, f) => a + f.weight, 0) || 1;
  const focusBlock = focusList.length ? [
    'DANH SÁCH DỊCH VỤ GHIM CỦA PHIÊN LIVE (setup sẵn, ưu tiên cao nhất):',
    ...focusList.map(f => `- ${f.name}${f.isPrimary ? ' [dịch vụ chính]' : ''} · tỉ lệ xoay vòng ${Math.round(f.weight / totalWeight * 100)}%${f.benefits ? ' · lợi ích: ' + f.benefits : ''}${f.audience ? ' · đối tượng: ' + f.audience : ''}`),
    focus ? `Dịch vụ ưu tiên lượt này: ${focus.name}.` : '',
    ...focusList.filter(f => f.sampleQuestions).map(f => `Câu hỏi mẫu cho ${f.name} (học góc hỏi, không chép nguyên văn):\n${f.sampleQuestions.split(/\n+/).filter(Boolean).slice(0, 5).map(x => '- ' + x.slice(0, 180)).join('\n')}`),
    'Xoay đều các dịch vụ đang bật theo tỉ lệ trên, không dồn mãi một dịch vụ. Host nhắc rõ dịch vụ nào thì ưu tiên dịch vụ đó ngay lượt này. Host chỉ nói giá/ưu đãi/CTA thì chọn dịch vụ ưu tiên lượt này và chuyển góc sang trải nghiệm, quy trình, đau/sưng, kết quả, đối tượng phù hợp, chăm sóc sau làm hoặc đặt lịch; hỏi giá vẫn tối đa 1/5 và không lặp ý giá liên tiếp.',
    'Mỗi comment chỉ gắn một dịch vụ trong danh sách, không trộn nhiều dịch vụ vào một comment, không bịa cam kết ngoài setup/transcript.',
  ].filter(Boolean).join('\n') : '';
  const customBlock = normalizeGeminiPrompt(customPrompt);
  return [
    'Bạn viết comment livestream tiếng Việt dưới vai người xem thường.',
    focusBlock,
    `PROMPT GEMINI TÙY CHỈNH (người dùng setup, áp dụng cùng dịch vụ cố định/persona/kho/host; nếu xung đột với luật cứng bên dưới thì luật cứng thắng):\n${customBlock}`,
    `Trả JSON đúng schema {"comments":[...]} gồm ĐÚNG ${count} comment, trừ trường hợp SKIP ở dưới thì trả {"comments":[]}.`,
    'Mỗi comment chỉ hỏi đúng một ý/thực thể host vừa nói trong transcript mới nhất. Nếu transcript mới nhất chỉ là CTA nhưng ngữ cảnh gần đây có dịch vụ/sản phẩm/giá/ưu đãi cụ thể, hỏi đúng thực thể/ý trong ngữ cảnh đó.',
    'Persona hiểu biết thấp VỀ DỊCH VỤ/SẢN PHẨM/QUY TRÌNH/GIÁ/ĐIỀU KIỆN ÁP DỤNG: hỏi ngây ngô nhưng có ích, ví dụ dịch vụ hợp da/trường hợp nào, làm mấy buổi, có đau hay kiêng gì không, giá áp dụng điều kiện nào, khác dòng kia chỗ nào, bao lâu thấy kết quả. Không bịa thông tin ngoài transcript/ngữ cảnh.',
    'CTA vận hành live không phải chủ đề: inbox, comment, thả tim, chia sẻ, còn thắc mắc gì không, cần tư vấn/hỗ trợ thêm, nhanh tay đăng ký. Nếu transcript chỉ có CTA và ngữ cảnh gần đây không có dịch vụ/sản phẩm/giá/ưu đãi/ý cụ thể thì trả {"comments":[]} để SKIP. Tuyệt đối không hỏi tào lao thao tác ai cũng biết như “inbox hỗ trợ là sao”, “có cần inbox không”, “comment là sao”, “hỗ trợ là sao”.',
    GEMINI_PERIOD_RULE,
    'Phong cách: ngắn, tự nhiên như khách thật gõ nhanh, thân thiện chân thành, không mỉa mai, không khen rỗng. Thường không dùng teencode quá nhiều vì nhìn giả: mỗi comment chỉ khoảng 1–3 viết tắt/teencode nhẹ tùy độ dài và kiểu gõ Page, phần còn lại viết gần đúng chính tả, dễ đọc; không viết tắt mọi từ, không bỏ dấu toàn câu theo mặc định, không dùng chuỗi khó đọc kiểu “lm s hêts”. Page tắt vừa cũng chỉ thỉnh thoảng tắt hơn, không phải mọi comment. Giữ kiểu gõ cố định của Page, kết thúc bằng dấu chấm.',
    `Viết tắt đời thường được chọn đúng ngữ cảnh: ${COMMON_ABBREVIATIONS.join('; ')}. Chỉ chọn vài từ hợp câu, không nhồi danh sách này vào một comment.`,
    'Không lặp cấu trúc câu, cách mở hay ý định với comment gần đây; mỗi comment khác nhau về cách mở/cách hỏi. Không biến mọi câu thành “… là sao cj.” Đa dạng diễn đạt giữa các Page: cùng một dịch vụ, mỗi Page hỏi một góc và một cấu trúc khác nhau.',
    `ĐA DẠNG Ý ĐỊNH (cứng): hỏi giá/ưu đãi tối đa 1 trong 5 comment liên tiếp, không lặp cùng ý định hai comment liền nhau. Xoay đều: hỏi dịch vụ, trải nghiệm, thời gian/liệu trình, địa điểm/chi nhánh, chăm sóc sau làm, đặt lịch, quy trình/chuẩn bị. Lượt này ưu tiên ý: ${suggestedIntents(recentComments)}.`,
    'KHÓA VAI XƯNG HÔ: mỗi comment chỉ dùng đúng cặp xưng hô cố định của Page đang gửi trong Persona Page bên dưới (khách tự xưng một cách, gọi host một cách). Không dùng đại từ ngoài cặp đó, không đổi vai giữa câu, không tự trả lời/tư vấn/báo giá như host hay shop. Khách chỉ hỏi host hoặc kể trải nghiệm của khách. Ví dụ trong prompt chỉ là mẫu cấu trúc, phải đổi xưng hô theo đúng cặp của Page.',
    'Khi phù hợp, mở bằng tình trạng cá nhân cụ thể của người hỏi và gắn 1 nỗi lo/mong muốn thật, không hỏi chung chung: “mày em thưa vs bị trổ đỏ”, “môi e bị khô, tróc vảy quanh năm”, “da em hay lên mụn ẩn”; sợ đậm quá/sưng/đau, muốn tự nhiên không cần kẻ, muốn màu đỏ cam đất nhẹ. Chỉ dùng tình trạng khớp dịch vụ/ngữ cảnh host, không bịa bệnh/trạng thái ngoài ngữ cảnh.',
    'Hỏi đúng 1 ý theo vòng đời dịch vụ: dịch vụ hợp trường hợp nào, trải nghiệm người từng làm, bao lâu bong/lên màu/làm lại, chi nhánh ở đâu/đi lại sao, sau làm kiêng gì/chăm sóc thế nào, đặt lịch sao, quy trình/chuẩn bị gì trước, cảm giác sau làm, dặm lại/bảo hành, xin review. Giá/combo/ưu đãi chỉ thỉnh thoảng theo trần ý định ở trên.',
    'Chen comment trải nghiệm xen kẽ comment hỏi để không toàn câu hỏi; trải nghiệm xưng đúng vai khách của Page, không mượn xưng hô của ví dụ. Trải nghiệm phải bám dịch vụ/ngữ cảnh, không bịa cam kết hay kết quả y khoa chắc chắn.',
    'Giọng người hỏi bám đúng persona Page đang gửi, không trộn persona Page khác vào cùng comment; đa dạng chỉ đến từ các Page khác nhau, mỗi Page giữ một cặp xưng hô cố định.',
    'Thỉnh thoảng mới hỏi da đẹp như host sao được, khoảng 1 lần/lô. Một chủ đề đã có 2–3 comment gần đây thì chen góc dịch vụ khác, không hỏi vòng vòng cùng một ý.',
    correctSpelling
      ? 'Persona đúng dấu: được viết hoa tên riêng/dịch vụ đúng chính tả.'
      : 'Persona sai/thiếu dấu: viết thường TOÀN BỘ comment, kể cả chữ đầu câu và tên dịch vụ/thương hiệu/thực thể; ví dụ restylen, không viết Restylen. Không viết hoa bất kỳ chữ nào.',
    'Cấm thuật ngữ hoá học. Cấm bịa giá, cam kết, hiệu quả hoặc thông tin ngoài transcript. Tên dịch vụ chỉ viết khi chắc chắn đúng chính tả phổ biến (tắm trắng, phun xăm, triệt lông, nâng cơ). Transcript STT/CC ghi sai kiểu “8 trắng/tám trắng/phun săm” thì KHÔNG chép vào comment và KHÔNG tự đoán sửa thành tên khác: bỏ hẳn ý đó, hỏi ý an toàn khác quanh dịch vụ/ngữ cảnh host. Cụm nghe chưa rõ kiểu “Tam” có thể là “tặng kèm”: hỏi lại host vừa nói tặng kèm hay tên riêng, không khẳng định Tam là tên dịch vụ/thương hiệu.',
    'Cấm câu generic như “e hỏi chút”, “c ơi e hỏi cái này”, “chị tư vấn giúp em với ạ” nếu không gắn thực thể/ý cụ thể.',
    personas ? `Persona Page:\n${personas}` : 'Persona Page: hiểu biết thấp, gõ sai/thiếu dấu tự nhiên.',
    (() => { const { profile, examples } = pickBankStructureExamples(bank, recentComments, 6);
      return examples.length ? `Mẫu cấu trúc học từ kho comment (${profile.total} câu, dài TB ${profile.avgWords} từ, teencode TB ${profile.avgTeencode}/câu): chỉ học cấu trúc câu/mở đầu/độ dài/cách hỏi, KHÔNG chép nguyên văn, đổi nội dung theo host và xưng hô/kiểu gõ của Page, không lặp cấu trúc/mở đầu của mẫu hay comment gần đây:\n${examples.map(ex => `- [${INTENT_LABELS[ex.intent] || ex.intent}] ${String(ex.text).slice(0, 140)}`).join('\n')}` : ''; })(),
    recentTranscripts.length ? `Transcript gần đây:\n${recentTranscripts.slice(0, 4).map(x => '- ' + String(x).slice(0, 500)).join('\n')}` : '',
    recentComments.length ? `Comment gần đây, không lặp lại ý/cấu trúc/câu gần giống trong 12 comment gần nhất:\n${recentComments.slice(0, 12).map(x => '- ' + String(x).slice(0, 180)).join('\n')}` : '',
    `Transcript mới nhất:\n${String(text || '').slice(0, 1600)}`,
    repairError ? `Output trước bị loại vì: ${repairError}. Hãy sửa và trả lại JSON đúng schema. Output trước: ${String(previous).slice(0, 500)}` : '',
  ].filter(Boolean).join('\n\n');
}
function parseGeminiResponse(json) {
  const parts = json?.candidates?.[0]?.content?.parts || [];
  const text = parts.map(p => p.text || '').join('').trim();
  if (!text) throw Error('Gemini không trả nội dung');
  const cleaned = text.replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/, '');
  return JSON.parse(cleaned);
}
function safeGeminiMessage(v) {
  return String(v || '').replace(/AIza[0-9A-Za-z_-]{10,}/g, '[key]')
    .replace(/\s+/g, ' ').trim().slice(0, 260);
}
function geminiHttpError(status, json, model = '') {
  const detail = safeGeminiMessage(json?.error?.message || json?.error?.status || '');
  const e = Error(`Gemini HTTP ${status}${model ? ` (model ${model})` : ''}${detail ? ': ' + detail : ''}`);
  e.status = status;
  e.model = model;
  e.retryable = status === 429 || status >= 500;
  return e;
}
async function listGeminiModels(st) {
  const ai = geminiKeyInfo(st);
  if (!ai.key) throw Error('chưa cấu hình Gemini API key');
  const r = await doFetch('https://generativelanguage.googleapis.com/v1beta/models?pageSize=1000', {
    method: 'GET',
    headers: { 'x-goog-api-key': ai.key },
    signal: AbortSignal.timeout(8000),
  });
  let json = {};
  try { json = await r.json(); } catch { /* xử lý theo status dưới */ }
  if (!r.ok) throw geminiHttpError(r.status, json);
  return (Array.isArray(json.models) ? json.models : [])
    .filter(m => !m.supportedGenerationMethods
      || m.supportedGenerationMethods.includes('generateContent'))
    .map(m => String(m.name || '').replace(/^models\//, ''))
    .filter(Boolean);
}
function geminiFlashCandidates(available, configured) {
  const usable = [...new Set(available.map(validGeminiModel))]
    .filter(m => /flash/i.test(m) && !/(pro|image|audio|live|tts|embedding)/i.test(m));
  const preferred = [configured, DEFAULT_GEMINI_MODEL, 'gemini-3.5-flash-lite',
    'gemini-3.8-flash', 'gemini-2.5-flash-lite'];
  const ranked = usable.sort((a, b) => {
    const lite = Number(/lite/i.test(b)) - Number(/lite/i.test(a));
    return lite || b.localeCompare(a, undefined, { numeric: true });
  });
  return [...new Set([...preferred.filter(m => usable.includes(m)), ...ranked])];
}
async function callGeminiOnce(st, prompt, count, modelOverride = '') {
  const ai = geminiKeyInfo(st);
  if (!ai.key) throw Error('chưa cấu hình Gemini API key');
  const model = validGeminiModel(modelOverride || ai.model);
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent`;
  const r = await doFetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'x-goog-api-key': ai.key },
    signal: AbortSignal.timeout(8000),
    body: JSON.stringify({
      contents: [{ role: 'user', parts: [{ text: prompt }] }],
      generationConfig: {
        temperature: 0.7,
        maxOutputTokens: 320,
        responseMimeType: 'application/json',
        responseSchema: {
          type: 'OBJECT',
          properties: {
            comments: {
              type: 'ARRAY', minItems: 0, maxItems: count,
              items: { type: 'STRING' },
            },
          },
          required: ['comments'],
        },
      },
    }),
  });
  let json = {};
  try { json = await r.json(); } catch { /* xử lý theo status dưới */ }
  if (!r.ok) throw geminiHttpError(r.status, json, model);
  return parseGeminiResponse(json);
}
async function generateAiHostComments(st, { text, count, recentTranscripts = [], recentComments = [], recentKeys = new Set(), page = null }) {
  const pages = st.pages || [];
  let repairError = '', previous = '', transientRetried = false;
  let model = geminiKeyInfo(st).model;
  let modelFallbackTried = false;
  let availableModels = [];
  for (let attempt = 0; attempt < 6; attempt++) {
    const prompt = buildGeminiPrompt({ text, count, recentTranscripts, recentComments, pages, page, bank: st.bank || [], repairError, previous, serviceFocus: activeServiceFocus(st), serviceFocusList: activeServiceFocusList(st), selectedServiceFocus: pickServiceFocus(st, text, recentComments), customPrompt: st.geminiPrompt });
    try {
      const raw = await callGeminiOnce(st, prompt, count, model);
      const valid = validateAiComments(raw, { text, count, recentKeys, recentComments, recentTranscripts, st, page });
      if (valid.ok) {
        st.geminiModel = model; // tự chữa cấu hình cũ/404 cho các lượt sau
        return { comments: valid.comments, qcs: valid.qcs || [], source: 'ai-host', model, availableModels, skipped: !!valid.skipped, skipReason: valid.skipReason || '' };
      }
      if (repairError) throw Error('Gemini output không đạt sau sửa: ' + valid.error);
      repairError = valid.error;
      previous = JSON.stringify(raw).slice(0, 500);
    } catch (e) {
      if (e?.status === 404 && !modelFallbackTried) {
        modelFallbackTried = true;
        try {
          availableModels = await listGeminiModels(st);
        } catch (listErr) {
          throw Error(`${e.message}; ListModels cũng lỗi: ${listErr.message}`);
        }
        const candidates = geminiFlashCandidates(availableModels, model)
          .filter(m => m !== model);
        if (!candidates.length)
          throw Error(`${e.message}; ListModels không có Flash generateContent khả dụng (${availableModels.slice(0, 12).join(', ') || 'rỗng'})`);
        model = candidates[0];
        repairError = ''; previous = '';
        continue;
      }
      if (e?.retryable && !transientRetried) {
        transientRetried = true;
        await new Promise(r => setTimeout(r, 300));
        continue;
      }
      throw e;
    }
  }
  throw Error('Gemini output không đạt');
}
// Test AI thật phía server: ListModels + generateContent transcript mẫu.
// Không ghi queue, không dispatch, không trả key; chỉ trả model/comment mẫu.
async function testGemini(st, { text = '', page = null } = {}) {
  const ai = geminiKeyInfo(st);
  if (!ai.configured) return { ok: false, source: 'fallback-host', model: ai.model,
    configuredModel: ai.model, availableFlashModels: [], comments: [],
    error: 'chưa cấu hình Gemini API key' };
  const sample = String(text || '').trim().slice(0, 1200)
    || 'Chị nói Restylen được tặng kèm hay Tam là tên dịch vụ vậy, đoạn tặng kèm em chưa nghe rõ, chị nhắc lại giúp em với ạ.';
  const testPage = page || st.pages.find(p => p.enabled) || {
    personaKnowledge: 'low', personaSpelling: 'natural', personaProfile: '', personaNotes: '', personaVoice: 'sinh-vien',
  };
  let availableModels = [];
  let listError = '';
  try { availableModels = await listGeminiModels(st); }
  catch (e) { listError = String(e.message || e).slice(0, 320); }
  try {
    const made = await generateAiHostComments(st, {
      text: sample, count: 1, recentTranscripts: [],
      recentComments: (st.queue || []).slice(-12).map(q => q.text).filter(Boolean),
      recentKeys: new Set(), page: testPage,
    });
    return { ok: true, source: made.source, model: made.model,
      configuredModel: ai.model,
      availableFlashModels: geminiFlashCandidates(
        availableModels.length ? availableModels : made.availableModels || [], made.model),
      comments: made.comments, sample, listError };
  } catch (e) {
    return { ok: false, source: 'fallback-host', model: st.geminiModel || ai.model,
      configuredModel: ai.model,
      availableFlashModels: geminiFlashCandidates(availableModels, ai.model),
      comments: [], sample, listError,
      error: String(e.message || e).slice(0, 420) };
  }
}
async function generateHostComments(st, { text, count, recentTranscripts = [], recentKeys = new Set(), recentTexts = [], page = null }) {
  const analysis = analyzeHostTranscript(text, recentTranscripts);
  if (analysis.shouldSkip && !activeServiceFocus(st))
    return { comments: [], source: 'skip-cta', skipped: true, skipReason: 'cta-only' };
  const recentComments = recentTexts.length ? recentTexts : st.queue.slice(-30).map(q => q.text);
  const fallbackComments = () => {
    const recentSets = recentComments.map(old => new Set(commentIntentTokens(old)));
    const similarityToRecent = c => {
      const set = new Set(commentIntentTokens(c));
      return Math.max(0, ...recentSets.map(old => {
        const hit = [...set].filter(x => old.has(x)).length;
        return Math.max(hit / Math.max(1, Math.min(set.size, old.size)),
          hit / Math.max(1, new Set([...set, ...old]).size));
      }));
    };
    const candidates = [];
    const seenCandidate = new Set();
    const normalizeCache = generateHostComments._normalizeCache ||= new Map();
    const normalizeKeyPrefix = [page?.id || '', page?.graphId || '', page?.username || '', page?.personaVoice || '', page?.personaSpelling || '', JSON.stringify(st.rules || [])].join('|') + '|';
    for (const raw of [...serviceFocusComments(st, page, text, recentComments), ...hostComments(text, page, recentKeys, recentTranscripts)]) {
      const cacheKey = normalizeKeyPrefix + raw;
      let c = normalizeCache.get(cacheKey);
      if (!c) {
        c = normalize(raw, st, page, { contextText: text });
        if (normalizeCache.size >= 5000) normalizeCache.clear();
        normalizeCache.set(cacheKey, c);
      }
      const key = textKey(c);
      if (!key || seenCandidate.has(key) || isCtaNonsenseComment(c) || pronounRoleError(c, page) || recentKeys.has(key)
        || intentGateError(c, recentComments) || strangeServiceTermError(c, text)
        || GENERIC_COMMENT_RE.test(c) || isEmptyPraiseOrSarcasm(c) || qcComparisonError(c)
        || /^(?:hoặc|và|nhưng|rồi|còn|thì|mà|để|vì|nên)(?=\s|$)/iu.test(c)
        || teencodeDensity(c).tooDense) continue;
      seenCandidate.add(key);
      candidates.push({ text: c, score: similarityToRecent(c) + recentComments.slice(-4).filter(old => commentAspect(old) === commentAspect(c)).length * 0.15 });
    }
    // Pool fallback có thể hàng nghìn câu: xếp theo độ mới trước, QC chấm
    // lần lượt ứng viên tốt nhất tới khi đủ số đạt, không chấm toàn bộ pool.
    candidates.sort((a, b) => a.score - b.score);
    const out = [], outQcs = [];
    let qcAttempts = 0;
    for (const { text: c } of candidates) {
      if (qcAttempts >= 80) break; // đủ ứng viên tốt nhất; không chấm cả pool hàng nghìn câu
      if (isRecentDuplicateText(c, [...recentComments, ...out])) continue;
      qcAttempts++;
      const qc = qcComment(c, { transcript: text, recentTranscripts, recentComments: [...recentComments, ...out], page, source: 'fallback-host' });
      if (!qc.pass) continue; // QC chặn trước hàng đợi, chọn ứng viên khác thay vì pump câu yếu
      out.push(c); outQcs.push(qc);
      if (out.length >= count) break;
    }
    out.qcs = outQcs;
    return out;
  };
  const ai = geminiKeyInfo(st);
  if (ai.configured) {
    try {
      return await generateAiHostComments(st, { text, count, recentTranscripts, recentComments, recentKeys, page });
    } catch (e) {
      const fb = fallbackComments();
      return { comments: fb, qcs: fb.qcs || [], source: 'fallback-host',
        fallbackReason: String(e.message || e).slice(0, 420) };
    }
  }
  const fb = fallbackComments();
  return { comments: fb, qcs: fb.qcs || [], source: 'fallback-host',
    fallbackReason: 'chưa cấu hình Gemini API key' };
}

/* ---------- tỉ lệ kho/host theo cửa sổ phiên gần đây ---------- */
function ratioWindow(st) {
  const since = st.sessionStartedAt || 0;
  const items = st.queue.filter(q => (q.source === 'bank' || q.source === 'host') && (!since || (q.createdAt || 0) >= since));
  return items.slice(-RATIO_WINDOW);
}
function shouldUseBank(st) {
  if (!st.bank.some(b => b.enabled && !b.used)) return false;
  const win = ratioWindow(st);
  const bankN = win.filter(q => q.source === 'bank').length;
  // chọn kho khi tỉ lệ kho trong cửa sổ còn dưới mục tiêu (cửa sổ rỗng + ratio>0 -> kho trước)
  return bankN * 100 < st.bankRatio * (win.length + 1);
}
function nextScheduledAt(st, gapSec, at = now()) {
  const pendingMax = Math.max(0, ...st.queue
    .filter(q => q.status === 'pending' || q.status === 'dispatching')
    .map(q => q.scheduledAt || 0));
  const base = Math.max(at, pendingMax, pendingMax ? (st.lastScheduledAt || 0) : 0);
  return base + gapSec * 1000;
}

const isSkippableTranscript = text => {
  const t = String(text || '').trim();
  return !t || /^\[?skip\]?$/i.test(t) || t.split(/\s+/).filter(Boolean).length < 3;
};
async function genQueue(st, text, source, opts = {}) {
  if (isSkippableTranscript(text)) { log(st, 'info', 'Transcript rỗng/thưa — SKIP, không sinh comment'); return []; }
  const hostAnalysis = analyzeHostTranscript(text, opts.recentTranscripts || []);
  if (hostAnalysis.shouldSkip) {
    log(st, 'info', 'Transcript chỉ là CTA vận hành live, không có dịch vụ/giá/ý cụ thể — SKIP, không hỏi inbox/comment/hỗ trợ là sao');
    return [];
  }
  const ctx = coordinationContext(st, opts);
  if (ctx) {
    const registered = registerCoordinationTranscript(ctx, text, { checkOnly: true });
    if (registered.duplicate) {
      log(st, 'info', 'Điều phối cùng live: transcript này đã sinh cho tài khoản này trong 90 giây — SKIP trùng worker');
      return [];
    }
  }
  const ceiling = opts.count ?? (source === 'auto-stt' ? st.autoCommentsPerChunk : st.commentsPerTranscript);
  let count = transcriptCommentCount(text, ceiling, opts.recentTranscripts || []);
  pruneStream(st);
  const pendingNow = st.queue.filter(q => q.status === 'pending' || q.status === 'dispatching');
  const horizon = Math.max(0, ...pendingNow.map(q => q.scheduledAt || 0));
  const spacingMaxSec = Math.max(st.spacingMin || 45, st.spacingMax || 90);
  const projectedLastAt = Math.max(now(), horizon) + count * spacingMaxSec * 1000;
  // Chỉ sinh khi sắp tới lượt gửi: còn chỗ cho trọn lô mới trong trần 5
  // và comment cuối hẹn trước hạn hủy pending đã setup (chừa 30s đệm).
  const horizonMs = Math.max(spacingMaxSec * 1000, pendingCancelAfterMs(st) - 30e3);
  if (pendingNow.length + count > MAX_PENDING || projectedLastAt > now() + horizonMs) {
    // Sinh (1 chunk/15-30s) nhanh hơn gửi (giãn 45-90s) thì backlog phình vô hạn,
    // comment hẹn 1 tiếng sau mới gửi sẽ lạc chủ đề host. Dừng sinh tới khi hàng chờ rút.
    if (!st.lastBacklogLogAt || now() - st.lastBacklogLogAt > 60e3) {
      st.lastBacklogLogAt = now();
      log(st, 'warn', `Hàng chờ ${pendingNow.length}/${MAX_PENDING}, lô mới hẹn tới ${new Date(projectedLastAt).toLocaleTimeString('vi-VN')} — chưa sinh comment mới để tránh comment cũ`);
    }
    return [];
  }
  const allPages = st.pages.filter(p => p.enabled && (st.platform === 'tiktok' || p.token)
    && !(p.cooldownUntil > now()));
  // Cùng live + pool Page giống nhau: Page đang được tài khoản khác giữ thì
  // không chọn nữa. Page của chính mình vẫn dùng tiếp được.
  const leaseFreePages = () => ctx ? allPages.filter(page => {
    const lease = activeLease(ctx, pageCoordKey(page, ctx.platform));
    return !lease || lease.ownerId === ctx.ownerId;
  }) : allPages;
  let pages = leaseFreePages();
  if (ctx) {
    // Nhiều tài khoản cùng live: chia pool Page cho các tài khoản đang chạy
    // thay vì mỗi tài khoản bám một Page sinh cả lô (gây 2 comment liên tiếp
    // cùng Page). Pool 2 Page/2 tài khoản -> mỗi lượt 1 comment/tài khoản,
    // comment của tài khoản kia chen giữa; pool 4 Page -> 2/tài khoản, mỗi
    // comment một Page khác nhau trong lô.
    const activeCount = Math.max(1, coordinationLimits(ctx).participants
      .filter(x => x.email === ctx.email || x.stream.runState === 'running').length);
    if (activeCount > 1) {
      const distinctPages = new Set(allPages.map(page => pageCoordKey(page, ctx.platform) || page.id)).size;
      count = Math.min(count, Math.max(1, Math.floor(distinctPages / activeCount)));
    }
  }
  const recentWindow = Math.min(240, Math.max(60, pages.length * 2));
  if (ctx && allPages.length && !pages.length) {
    log(st, 'warn', `Điều phối cùng live: mọi ${st.platform === 'tiktok' ? 'tài khoản TikTok' : 'Page'} đang được tài khoản khác giữ — SKIP sinh để không trùng đích`);
    return [];
  }
  if (ctx) registerCoordinationTranscript(ctx, text);
  const recentTexts = queueSequenceItems(st, ctx).slice(-recentWindow).map(q => q.text);
  const recentKeys = new Set(recentTexts.map(q => textKey(q)));
  const made = [];
  const lo = Math.min(st.spacingMin || 45, st.spacingMax || 90);
  const hi = Math.max(st.spacingMin || 45, st.spacingMax || 90);
  for (let n = 0; n < count; n++) {
    // Chọn Page giãn vòng theo chuỗi đã gửi + đang chờ (kể cả comment vừa
    // sinh trong lô): không Page nào gửi 2 comment liên tiếp nếu còn Page
    // khả dụng khác, và Page vừa dùng gần đây bị phạt điểm để xoay đều.
    pages = leaseFreePages();
    if (ctx && allPages.length && !pages.length) break;
    const page = pages.length
      ? choosePageForComment(st, pages, queueSequenceItems(st, ctx))
      : null;
    // Page ở khâu sinh chỉ là gợi ý persona. Không khóa Page, không lease,
    // không cập nhật lastAssignedAt: comment pending bị hủy theo thời gian
    // thì Page vẫn nguyên lượt/quota/cooldown cho comment tiếp theo.
    if (page) st.lastPageIdx = st.pages.indexOf(page);
    let txt = '', src = '', generationSource = '', qc = null;
    if (!hostAnalysis.hasCta && shouldUseBank(st)) {
      const avail = st.bank.filter(b => b.enabled && !b.used)
        .map(b => {
          const candidate = normalize(b.text, st, page, { contextText: text });
          return { b, candidate, qc: qcComment(candidate, { transcript: text, recentTranscripts: opts.recentTranscripts || [], recentComments: recentTexts, page, source: 'bank' }) };
        })
        .filter(x => x.qc.pass && !isCtaNonsenseComment(x.candidate)
          && !pronounRoleError(x.candidate, page)
          && !isRecentDuplicateText(x.candidate, recentTexts));
      if (avail.length) {
        // Ưu tiên ý định chưa xuất hiện trong 2 comment gần nhất để kho
        // không dồn một ý (vd toàn hỏi giá); QC đã chặn trần 1/5 giá.
        const recentIntents = recentTexts.slice(-2).map(old => commentAspect(old));
        const diverse = avail.filter(x => !recentIntents.includes(commentAspect(x.candidate)));
        const pool = diverse.length ? diverse : avail;
        const pickBank = pool[Math.floor(Math.random() * pool.length)];
        pickBank.b.used = true; pickBank.b.usedAt = now(); pickBank.b.updatedAt = now(); st.bankUpdatedAt = now();
        txt = pickBank.candidate; qc = pickBank.qc; src = 'bank'; generationSource = 'bank';
      }
    }
    if (!txt) {
      // Sinh riêng cho đúng Page sẽ gửi comment này. Sinh một lô theo persona
      // Page đầu rồi gán Page khác là nguyên nhân lộn cặp xưng hô.
      const hostGeneration = await generateHostComments(st, {
        text, count: 1, recentTranscripts: opts.recentTranscripts || [], recentKeys, recentTexts, page,
      });
      if (hostGeneration.fallbackReason)
        log(st, 'warn', `Gemini fallback-host: ${hostGeneration.fallbackReason}`);
      const pick = hostGeneration.comments[0];
      if (!pick) continue; // không bám được ý cụ thể thì SKIP, không generic
      txt = normalize(pick, st, page, { contextText: text }); src = 'host'; generationSource = hostGeneration.source;
      qc = hostGeneration.qcs?.[0] || null;
    }
    // Cổng luật cứng cuối trước pending: 8 trắng/lặp ý/trần giá thì chặn.
    qc = qcComment(txt, { transcript: text, recentTranscripts: opts.recentTranscripts || [], recentComments: recentTexts, page, source: generationSource || src });
    if (!qc.pass) {
      log(st, 'warn', `QC ${qc.score}/${QC_THRESHOLD} chặn comment trước hàng đợi: “${txt}” · ${qc.reasons.join('; ')}`);
      continue;
    }
    if (isCtaNonsenseComment(txt) || pronounRoleError(txt, page) || isRecentDuplicateText(txt, recentTexts)) continue;
    recentTexts.push(txt); recentKeys.add(textKey(txt));
    const rawGap = lo + Math.floor(Math.random() * (hi - lo + 1));
    const gap = Math.max(5, Math.round(rawGap / (st.speed > 0 ? st.speed : 1)));
    let scheduledAt = nextScheduledAt(st, gap); // cộng dồn sau item pending cuối, không stacking cùng giờ
    if (ctx) {
      // Rate toàn cục theo live: hai tài khoản không nhân đôi nhịp. Mốc cuối
      // tính cả pending/dispatching/sent của tài khoản kia; giãn toàn cục là
      // spacingMin lớn nhất trong các tài khoản đang chạy cùng live.
      const limits = coordinationLimits(ctx);
      const globalBase = Math.max(0, ...coordinationQueue(ctx)
        .filter(q => ['pending', 'dispatching', 'sent', 'dry_run', 'needs_review'].includes(q.status))
        .map(q => ['sent', 'dry_run'].includes(q.status) ? (q.sentAt || 0)
          : q.status === 'needs_review' ? (q.failedAt || q.claimedAt || 0)
            : Math.max(q.scheduledAt || 0, q.claimedAt || 0)));
      if (globalBase) scheduledAt = Math.max(scheduledAt, globalBase + limits.spacingSec * 1000);
    }
    st.lastScheduledAt = scheduledAt;
    const item = {
      id: id(), text: txt, source: src, generationSource, pageId: null, pageName: '',
      suggestedPageId: page?.id || null, suggestedPageName: page?.name || '',
      status: 'pending', approved: st.autoApprove !== false, createdAt: now(), scheduledAt,
      expiresAt: now() + pendingCancelAfterMs(st), gapSec: gap,
      transcript: String(text || '').slice(0, 500), qc, externalId: '', error: '', attempts: 0,
      idempotencyKey: id(),
      coordination: ctx ? { platform: ctx.platform, liveKey: ctx.liveKey, liveId: ctx.liveId, graphId: '', username: '', targetKey: '', ownerLabel: ctx.ownerLabel } : undefined,
    };
    st.queue.push(item); made.push(item);
  }
  const win = ratioWindow(st);
  st.bankCount = win.filter(q => q.source === 'bank').length;
  st.hostCount = win.filter(q => q.source === 'host').length;
  pruneStream(st);
  const sourceSummary = made.map(m => m.generationSource || m.source).join(',') || 'skip';
  log(st, made.length ? 'ok' : 'warn', `Transcript (${source}/${sourceSummary}) → ${made.length} comment: ` + made.map(m => m.text).join(' '));
  if (!pages.length && made.length) log(st, 'warn', 'Chưa có Page/tài khoản bật — comment chờ gán Page');
  if (ctx && made.length)
    log(st, 'info', `Điều phối cùng live ${ctx.liveKey}: ${ctx.ownerLabel} sinh ${made.length} comment pending (Page chỉ gán lúc dispatch)`);
  return made;
}

/* ---------- dispatch: claim lưu trước Graph, retry max 3 backoff -> failed ---------- */
function failItem(st, item, message) {
  item.error = String(message || 'Lỗi gửi');
  item.claimedAt = 0;
  if ((item.attempts || 0) >= MAX_ATTEMPTS) {
    item.status = 'failed'; item.failedAt = now();
    log(st, 'error', `Gửi thất bại sau ${item.attempts} lần: “${item.text}” · ${item.error}`);
    return { error: item.error, failed: true };
  }
  const backoffSec = Math.min(300, 60 * 2 ** ((item.attempts || 1) - 1));
  item.status = 'pending'; unassignPendingPage(item);
  item.retryAt = now() + backoffSec * 1000;
  item.scheduledAt = Math.max(item.scheduledAt || 0, item.retryAt);
  log(st, 'error', `Gửi lỗi (lần ${item.attempts}/${MAX_ATTEMPTS}, thử lại sau ${backoffSec}s): ${item.error}`);
  return { error: item.error, retryAt: item.retryAt };
}
function assignPageAtDispatch(st, item, ctx = null, { excludePageIds = [] } = {}) {
  // Page thật chỉ gán tại dispatch/claim. Ưu tiên Page gợi ý lúc sinh nếu
  // còn khả dụng + hợp xưng hô + không lặp Page vừa gửi; nếu không, chọn
  // Page khác. Không cập nhật lastAssignedAt/quota/cooldown ở bước gán.
  const available = availablePagesForItem(st, item, ctx, { excludePageIds })
    .filter(page => !pronounRoleError(item.text, page));
  if (!available.length) return null;
  const preceding = precedingSentItems(st, item, ctx);
  const last = preceding[preceding.length - 1];
  const notLast = last ? available.filter(page =>
    !identityOverlap(pageIdentityKeys(page, st.platform), itemIdentityKeys(st, last))) : available;
  const pool = notLast.length ? notLast : available;
  const suggested = pool.find(page => page.id === item.suggestedPageId);
  const page = suggested || choosePageForComment(st, pool, preceding);
  if (!page) return null;
  item.pageId = page.id; item.pageName = page.name;
  item.suggestedPageId = page.id; item.suggestedPageName = page.name;
  return page;
}
function unassignPendingPage(item, suggestedPage = null) {
  if (suggestedPage) { item.suggestedPageId = suggestedPage.id; item.suggestedPageName = suggestedPage.name; }
  else if (item.pageId && !item.suggestedPageId) { item.suggestedPageId = item.pageId; item.suggestedPageName = item.pageName || ''; }
  item.pageId = null; item.pageName = '';
  if (item.coordination) item.coordination = { ...item.coordination, graphId: '', username: '', targetKey: '' };
}
async function dispatch(st, item, opts = {}) {
  const saveFn = opts.save || (async () => {});
  const ctx = coordinationContext(st, opts);
  if (item.status === 'sent') return { duplicate: true, externalId: item.externalId };
  if (['failed', 'cancelled', 'dry_run', 'needs_review'].includes(item.status))
    return { duplicate: true, terminal: true, status: item.status };
  if (item.status === 'dispatching') return { duplicate: true, dispatching: true };
  if (item.approved === false && !opts.force) return { held: true };
  if (item.retryAt && item.retryAt > now() && !opts.force) return { postponed: true, retryAt: item.retryAt };
  if (st.platform === 'tiktok') return { waitingWorker: true }; // TikTok chỉ worker trình duyệt pull/ack, nút tay không giành job/đốt attempts
  // Hủy theo thời gian trước khi gán Page: chỉ mất comment, Page không
  // mất lượt/quota/cooldown. Page tắt/xóa/cooldown cũng không hủy comment;
  // tới dispatch sẽ gán Page khả dụng khác, chưa có thì chờ tới hạn hủy.
  if (item.pageId && !item.suggestedPageId) { item.suggestedPageId = item.pageId; item.suggestedPageName = item.pageName || ''; }
  unassignPendingPage(item);
  cancelExpiredPending(st);
  if (item.status === 'cancelled') return { cancelled: true, expired: true, error: item.error };
  const duplicateRecheck = recheckBeforeDispatch(st, item, ctx);
  if (duplicateRecheck) return duplicateRecheck;
  if (!item.qc?.pass) {
    const suggestedPage = st.pages.find(p => p.id === item.suggestedPageId) || null;
    const qc = qcComment(item.text, {
      transcript: item.transcript || '', page: suggestedPage, source: item.source || 'host',
      recentComments: precedingSentItems(st, item, ctx).map(q => q.text),
    });
    item.qc = qc;
    if (!qc.pass) {
      cancelPendingComment(st, item, now(), `Luật cứng chặn trước khi gửi: ${qc.reasons.join('; ')}`);
      log(st, 'warn', `Luật cứng chặn comment pending cũ: “${item.text}” · ${item.error}`);
      return { cancelled: true, error: item.error, qc };
    }
  }
  const sentHourPre = st.queue.filter(q => q.status === 'sent' && q.sentMode !== 'dry_run'
    && q.sentAt > now() - 3600e3).length;
  if (sentHourPre >= st.hourlyLimit) { item.error = 'Đạt giới hạn/giờ'; return { postponed: true }; }
  if (ctx) {
    const limits = coordinationLimits(ctx);
    const globalQueue = coordinationQueue(ctx);
    const duplicate = globalQueue.find(q => q.id !== item.id && q._ownerId !== ctx.ownerId
      && ['pending', 'dispatching', 'sent', 'needs_review'].includes(q.status)
      && isNearDuplicateText(item.text, q.text)
      && ((q.createdAt || 0) < (item.createdAt || 0) || q.status !== 'pending'));
    if (duplicate) {
      cancelPendingComment(st, item, now(), `Trùng nội dung với ${duplicate._ownerLabel} trên cùng live — huỷ comment để không đăng trùng (không mất lượt Page)`);
      log(st, 'warn', `Điều phối cùng live: ${item.error}: “${item.text}”`);
      return { cancelled: true, coordination: true, error: item.error };
    }
    const sentHourGlobal = globalQueue.filter(q => q.status === 'sent' && q.sentMode !== 'dry_run'
      && q.sentAt > now() - 3600e3).length;
    if (sentHourGlobal >= limits.hourlyLimit) {
      item.error = `Đạt giới hạn toàn cục ${limits.hourlyLimit}/giờ trên cùng live`;
      return { postponed: true, coordination: true, error: item.error };
    }
    const lastGlobalAt = Math.max(0, ...globalQueue
      .filter(q => q.id !== item.id && (q.status === 'sent' || q.status === 'dispatching'))
      .map(q => q.sentAt || q.claimedAt || 0));
    const nextGlobalAt = lastGlobalAt ? lastGlobalAt + limits.spacingSec * 1000 : 0;
    if (nextGlobalAt > now()) {
      item.scheduledAt = Math.max(item.scheduledAt || 0, nextGlobalAt);
      item.retryAt = nextGlobalAt;
      item.error = `Chờ giãn cách toàn cục ${limits.spacingSec}s trên cùng live`;
      return { postponed: true, coordination: true, error: item.error, retryAt: item.retryAt };
    }
  }
  let assignedPage = assignPageAtDispatch(st, item, ctx);
  if (!assignedPage) {
    const available = availablePagesForItem(st, item, ctx);
    item.error = available.length
      ? 'Chưa có Page khả dụng hợp xưng hô của comment để gán lúc gửi'
      : 'Chưa có Page bật để gán lúc gửi';
    return { postponed: true, coordination: !!ctx, error: item.error }; // chờ Page khác hoặc hạn hủy theo thời gian
  }
  if (ctx && assignedPage) {
    if (!reserveCoordinationPage(ctx, assignedPage, {
      itemId: item.id, expiresAt: now() + CLAIM_LEASE_MS,
    })) {
      unassignPendingPage(item, assignedPage);
      item.scheduledAt = now() + 30e3; item.retryAt = item.scheduledAt;
      item.error = 'Page đích vừa được tài khoản khác giữ trên cùng live — hoãn để gán lại lúc gửi';
      return { postponed: true, coordination: true, error: item.error, retryAt: item.retryAt };
    }
    item.coordination = { platform: ctx.platform, liveKey: ctx.liveKey, liveId: ctx.liveId, graphId: assignedPage.graphId || '', username: '', targetKey: pageCoordKey(assignedPage, ctx.platform), ownerLabel: ctx.ownerLabel };
  }
  const sentHour = st.queue.filter(q => q.status === 'sent' && q.sentMode !== 'dry_run'
    && q.sentAt > now() - 3600e3).length;
  if (sentHour >= st.hourlyLimit) { item.error = 'Đạt giới hạn/giờ'; return { postponed: true }; }
  // Claim + lưu TRƯỚC khi gọi Graph: crash/race sau bước này không gửi trùng lặng lẽ
  item.status = 'dispatching'; item.claimedAt = now(); item.claimId = id();
  item.attempts = (item.attempts || 0) + 1;
  item.idempotencyKey ||= item.id;
  try { await saveFn(); } catch (e) {
    item.status = 'pending'; item.attempts--; item.claimedAt = 0; unassignPendingPage(item);
    return { error: 'Không lưu được claim, chưa gửi: ' + String(e.message || e) };
  }
  try {
    if (st.mode === 'eaa_live' && st.platform === 'facebook') {
      const page = st.pages.find(p => p.id === item.pageId);
      const token = decryptToken(page?.token);
      if (!page || !token) throw Error('Chưa có Page/token');
      if (!/^\d{5,}$/.test(String(st.liveObjectId || ''))) throw Error(st.liveNeedsResolve
        ? 'Link live dạng rút gọn chưa resolve được Graph ID — dán Graph object ID thật vào ô Live Object ID'
        : 'Chưa có Graph object ID của live');
      const r = await graphFetch(`https://graph.facebook.com/v21.0/${encodeURIComponent(st.liveObjectId)}/comments`, {
        method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: new URLSearchParams({ message: item.text, access_token: token }),
      });
      let j;
      try { j = await r.json(); } catch {
        if (r.ok) { const e = Error('Graph đã nhận nhưng không đọc được phản hồi'); e.needsReview = true; throw e; }
        throw Error('Graph API lỗi ' + r.status);
      }
      if (!r.ok || j.error) {
        const e = Error(j.error?.message || 'Graph API lỗi');
        e.graphCode = j.error?.code; e.graphSubcode = j.error?.error_subcode;
        throw e;
      }
      item.externalId = j.id || '';
    } else if (st.mode === 'eaa_live' && st.platform === 'tiktok') {
      throw Error('TikTok gửi thật qua worker trình duyệt (workerPoll/workerAck)');
    }
    item.status = 'sent'; item.sentAt = now(); item.sentMode = st.mode; item.error = ''; item.claimedAt = 0; item.retryAt = 0;
    if (ctx && assignedPage) reserveCoordinationPage(ctx, assignedPage, {
      itemId: item.id, expiresAt: now() + Math.max(60e3, coordinationLimits(ctx).spacingSec * 1000),
    });
    const pg = st.pages.find(p => p.id === item.pageId);
    if (pg) { pg.sentCount = (pg.sentCount || 0) + 1; pg.lastUsedAt = now(); pg.lastAssignedAt = Math.max(pg.lastAssignedAt || 0, pg.lastUsedAt); }
    log(st, 'ok', `${st.mode === 'eaa_live' ? 'THẬT' : 'DRY-RUN'} · ${item.pageName || st.platform}: “${item.text}” ${item.externalId ? '· ' + item.externalId : ''}`);
    return { ok: true, externalId: item.externalId };
  } catch (e) {
    // Timeout sau khi POST: Graph có thể đã đăng -> needs_review, tuyệt đối không tự retry gây trùng
    if (e?.needsReview || e?.name === 'TimeoutError' || e?.name === 'AbortError') {
      item.status = 'needs_review'; item.failedAt = now(); item.claimedAt = 0; item.retryAt = 0;
      item.error = 'Kết quả gửi không rõ (timeout/mất phản hồi) — kiểm tra live trước khi gửi lại tay';
      log(st, 'warn', `Comment needs_review, không tự gửi lại: “${item.text}”`);
      return { needsReview: true, error: item.error };
    }
    // Token chết / rate-limit ở quy mô 80 Page: 1 Page hỏng không được đốt
    // attempts của comment rồi lặp lại mỗi vòng. Tắt/cooldown Page đó và
    // trả comment về hàng chờ để gán Page khác, không tính lần thử này.
    const code = e?.graphCode;
    const subcode = e?.graphSubcode;
    const errMsg = String(e?.message || e || 'Lỗi gửi');
    const kind = classifyGraphError(code, subcode, errMsg);
    const isObjectConfigError = st.platform === 'facebook' && (kind === 'permission' || kind === 'object_not_found');
    const pg = st.pages.find(p => p.id === item.pageId);
    // Thử MỌI Page trước khi dừng: Page đầu bị #10/100-33 không có nghĩa các
    // Page còn lại cũng vậy (token/quyền từng Page khác nhau). Graph đã từ
    // chối nên comment chắc chắn chưa đăng, gán Page khác an toàn, không
    // đốt attempts. Chỉ khi hết Page chưa thử mới dừng + báo đỏ.
    item.triedPageIds = [...new Set([...(item.triedPageIds || []), ...(item.pageId ? [item.pageId] : [])])];
    const untriedPages = isObjectConfigError
      ? st.pages.filter(p => p.enabled && p.token && !(p.cooldownUntil > now()) && !item.triedPageIds.includes(p.id)
          && !pronounRoleError(item.text, p)
          && (!ctx || !activeLease(ctx, pageCoordKey(p, ctx.platform)) || activeLease(ctx, pageCoordKey(p, ctx.platform)).ownerId === ctx.ownerId))
      : [];
    st.lastDispatchError = {
      at: now(),
      code: code ?? null,
      subcode: subcode ?? null,
      kind,
      kindLabel: GRAPH_KIND_LABEL[kind] || kind,
      message: errMsg,
      liveObjectId: st.liveObjectId || '',
      itemId: item.id,
      pageId: item.pageId || '',
      pageName: pg?.name || item.pageName || '',
      triedPages: item.triedPageIds.map(pid => st.pages.find(p => p.id === pid)?.name || pid),
      exhausted: isObjectConfigError && !untriedPages.length,
      configError: !!isObjectConfigError,
    };
    if (isObjectConfigError && untriedPages.length) {
      const nextPage = choosePageForComment(st, untriedPages, precedingSentItems(st, item, ctx));
      if (ctx && pg) releaseCoordinationLease(ctx, pg);
      item.status = 'pending'; item.claimedAt = 0;
      item.attempts = Math.max(0, (item.attempts || 1) - 1);
      unassignPendingPage(item, nextPage); // pending không khóa Page; dispatch sau mới gán thật
      item.retryAt = now() + 1000;
      item.scheduledAt = Math.max(item.scheduledAt || 0, item.retryAt);
      item.error = `Page ${pg?.name || ''} bị Graph từ chối (${GRAPH_KIND_LABEL[kind]}) — đang thử Page ${nextPage.name} (đã thử: ${st.lastDispatchError.triedPages.join(', ')})`;
      log(st, 'warn', `Dispatch ${GRAPH_KIND_LABEL[kind]} ở Page ${pg?.name || ''}: ${errMsg}. Thử Page tiếp theo ${nextPage.name}, chưa dừng phiên.`);
      return { postponed: true, reassigned: true, kind, error: item.error, lastDispatchError: st.lastDispatchError };
    }
    if (isObjectConfigError) {
      item.status = 'failed'; item.failedAt = now(); item.claimedAt = 0; item.retryAt = 0;
      item.error = (code != null ? `[Graph ${code}${subcode != null ? '/' + subcode : ''}] ` : '') + errMsg;
      stopTool(st);
      st.liveObjectVerifyStatus = 'failed';
      st.liveObjectVerifyError = item.error;
      st.liveObjectVerifyAt = now();
      st.liveObjectVerifyReason = 'Dispatch gặp lỗi object/quyền Graph — đã dừng chạy để không đốt attempts';
      if (ctx && pg) releaseCoordinationLease(ctx, pg);
      log(st, 'error', `DỪNG DISPATCH (lỗi cấu hình phiên live ${code != null ? code + '/' + (subcode ?? '') : ''}): ${errMsg}. Dán link live đầy đủ hoặc Graph object ID đúng ở Bước 1.1.`);
      return { stopped: true, configError: true, error: item.error, lastDispatchError: st.lastDispatchError };
    }
    if (pg && kind === 'token_invalid') {
      pg.enabled = false; pg.verificationStatus = 'token_invalid'; pg.tokenError = String(e.message || e);
      if (ctx) releaseCoordinationLease(ctx, pg);
      item.status = 'pending'; item.pageId = null; item.pageName = ''; item.suggestedPageId = null; item.suggestedPageName = ''; item.claimedAt = 0;
      item.attempts = Math.max(0, (item.attempts || 1) - 1); item.retryAt = now() + 1000;
      item.scheduledAt = Math.max(item.scheduledAt || 0, item.retryAt);
      item.error = 'Page token hết hạn/bị thu hồi — đã tắt Page, comment chờ gán Page khác lúc gửi';
      log(st, 'error', `Tắt Page ${pg.name}: token lỗi (${code}). Comment trả hàng chờ gán Page khác.`);
      return { postponed: true, reassigned: true, error: item.error };
    }
    if (pg && kind === 'rate_limit') {
      pg.cooldownUntil = now() + 15 * 60e3; pg.tokenError = 'Graph rate-limit, nghỉ 15 phút';
      if (ctx) releaseCoordinationLease(ctx, pg);
      item.status = 'pending'; item.pageId = null; item.pageName = ''; item.suggestedPageId = null; item.suggestedPageName = ''; item.claimedAt = 0;
      item.attempts = Math.max(0, (item.attempts || 1) - 1); item.retryAt = now() + 1000;
      item.scheduledAt = Math.max(item.scheduledAt || 0, item.retryAt);
      item.error = 'Page bị Graph rate-limit — Page nghỉ 15 phút, comment chờ gán Page khác lúc gửi';
      log(st, 'warn', `Page ${pg.name} rate-limit (${code}), cooldown 15 phút, comment gán lại Page khác.`);
      return { postponed: true, reassigned: true, error: item.error };
    }
    return failItem(st, item, e.message || e);
  }
}
// Quét TOÀN BỘ queue tới giờ (kể cả item cũ), không chỉ item vừa sinh
async function dispatchDue(st, opts = {}) {
  pruneStream(st);
  if (st.runState !== 'running' && !opts.force) return { skipped: true, results: [] };
  if (st.platform === 'tiktok') return { waitingWorker: true, results: [] };
  const due = st.queue
    .filter(q => q.status === 'pending' && q.approved !== false
      && (q.scheduledAt || 0) <= now() && (!q.retryAt || q.retryAt <= now()))
    .sort((a, b) => (a.scheduledAt || 0) - (b.scheduledAt || 0));
  const results = [];
  const ctx = coordinationContext(st, opts);
  const restSpacingSec = ctx ? coordinationLimits(ctx).spacingSec : (st.spacingMin || 45);
  // Chống burst: mỗi lượt chỉ gửi 1 comment. Item đầu bị huỷ vì trùng ý/lặp
  // Page thì xét item tới giờ tiếp theo ngay, không để lượt gửi trống.
  let attempted = 0;
  for (const item of due) {
    attempted++;
    const result = await dispatch(st, item, opts);
    results.push({ id: item.id, ...result });
    if (!result.cancelled) break;
  }
  const rest = due.slice(attempted).filter(item => item.status === 'pending');
  rest.forEach((item, i) => {
    item.scheduledAt = now() + restSpacingSec * 1000 * (i + 1);
    item.retryAt = 0;
  });
  if (rest.length) st.lastScheduledAt = Math.max(st.lastScheduledAt || 0, rest[rest.length - 1].scheduledAt);
  pruneStream(st);
  return { results, dispatched: results.filter(r => r.ok).length };
}

/* TikTok claim: worker pull là điểm gửi thật nên phải áp cùng điều phối như
   dispatch Facebook tại thời điểm claim, không chỉ lúc sinh comment. Hàm này
   chỉ claim tối đa 1 job; transaction/version của save() ở handler bảo vệ hai
   worker/instance đồng thời, claimId + idempotencyKey giữ nguyên cho ack. */
function claimTikTokJob(st, opts = {}) {
  pruneStream(st);
  const ctx = coordinationContext(st, opts);
  for (const q of st.queue) if (q.status === 'pending') unassignPendingPage(q);
  if (st.runState !== 'running') return { items: [], coordination: ctx ? coordinationStatus(ctx) : null };
  const sentHour = st.queue.filter(q => q.status === 'sent' && q.sentMode !== 'dry_run'
    && q.sentAt > now() - 3600e3).length;
  if (sentHour >= st.hourlyLimit) return { items: [], postponed: true, error: 'Đạt giới hạn/giờ',
    coordination: ctx ? coordinationStatus(ctx) : null };
  const due = st.queue
    .filter(q => q.status === 'pending' && q.approved !== false
      && (q.scheduledAt || 0) <= now() && (!q.retryAt || q.retryAt <= now()))
    .sort((a, b) => (a.scheduledAt || 0) - (b.scheduledAt || 0));
  const limits = ctx ? coordinationLimits(ctx) : null;
  const globalQueue = ctx ? coordinationQueue(ctx) : [];
  let claimed = null;
  for (const item of due) {
    let assignedPage = null;
    if (recheckBeforeDispatch(st, item, ctx)) continue;
    if (!item.qc?.pass) {
      const qc = qcComment(item.text, {
        transcript: item.transcript || '', page: st.pages.find(pg => pg.id === item.suggestedPageId) || null, source: item.source || 'host',
        recentComments: precedingSentItems(st, item, ctx).map(q => q.text),
      });
      item.qc = qc;
      if (!qc.pass) {
        cancelPendingComment(st, item, now(), `Luật cứng chặn trước khi gửi: ${qc.reasons.join('; ')}`);
        log(st, 'warn', `QC chặn comment TikTok pending cũ: “${item.text}” · ${item.error}`);
        continue;
      }
    }
    if (ctx) {
      const duplicate = globalQueue.find(q => q.id !== item.id && q._ownerId !== ctx.ownerId
        && ['pending', 'dispatching', 'sent', 'dry_run', 'needs_review'].includes(q.status)
        && isNearDuplicateText(item.text, q.text)
        && ((q.createdAt || 0) < (item.createdAt || 0) || q.status !== 'pending'));
      if (duplicate) {
        cancelPendingComment(st, item, now(), `Trùng nội dung với ${duplicate._ownerLabel} trên cùng live TikTok — huỷ comment để không đăng trùng (không mất lượt tài khoản)`);
        log(st, 'warn', `Điều phối TikTok cùng live: ${item.error}: “${item.text}”`);
        continue;
      }
      const sentHourGlobal = globalQueue.filter(q => q.status === 'sent' && q.sentMode !== 'dry_run'
        && q.sentAt > now() - 3600e3).length;
      if (sentHourGlobal >= limits.hourlyLimit) {
        item.error = `Đạt giới hạn toàn cục ${limits.hourlyLimit}/giờ trên cùng live TikTok`;
        item.retryAt = now() + 30e3; item.scheduledAt = Math.max(item.scheduledAt || 0, item.retryAt);
        log(st, 'warn', `Điều phối TikTok cùng live: hoãn claim, ${item.error}`);
        break;
      }
      const lastGlobalAt = Math.max(0, ...globalQueue
        .filter(q => q.id !== item.id && ['sent', 'dry_run', 'dispatching', 'needs_review'].includes(q.status))
        .map(q => q.sentAt || q.failedAt || q.claimedAt || 0));
      const nextGlobalAt = lastGlobalAt ? lastGlobalAt + limits.spacingSec * 1000 : 0;
      if (nextGlobalAt > now()) {
        item.scheduledAt = Math.max(item.scheduledAt || 0, nextGlobalAt);
        item.retryAt = nextGlobalAt;
        item.error = `Chờ giãn cách toàn cục ${limits.spacingSec}s trên cùng live TikTok`;
        log(st, 'info', `Điều phối TikTok cùng live: ${item.error}`);
        break;
      }
    }
    assignedPage = assignPageAtDispatch(st, item, ctx);
    if (!assignedPage) {
      item.scheduledAt = now() + 30e3; item.retryAt = item.scheduledAt;
      item.error = ctx
        ? 'Mọi tài khoản TikTok khả dụng đang được tài khoản tool khác giữ trên cùng live — hoãn claim'
        : 'Chưa có tài khoản TikTok bật/hợp xưng hô để gán lúc claim';
      log(st, 'warn', `TikTok workerPoll: ${item.error}`);
      continue;
    }
    if (ctx && !reserveCoordinationPage(ctx, assignedPage, {
      itemId: item.id, expiresAt: now() + Math.max(COORD_PAGE_LEASE_MS, WORKER_LEASE_MS),
    })) {
      unassignPendingPage(item, assignedPage);
      item.scheduledAt = now() + 30e3; item.retryAt = item.scheduledAt;
      item.error = 'Tài khoản TikTok đích vừa được tài khoản tool khác giữ trên cùng live — hoãn claim';
      continue;
    }
    item.coordination = ctx ? { platform: 'tiktok', liveKey: ctx.liveKey, liveId: ctx.liveId,
      graphId: '', username: tiktokUsername(assignedPage),
      targetKey: pageCoordKey(assignedPage, 'tiktok'), ownerLabel: ctx.ownerLabel } : item.coordination;
    item.status = 'dispatching'; item.claimedAt = now(); item.claimId = id();
    item.claimExpiresAt = now() + WORKER_LEASE_MS;
    item.attempts = (item.attempts || 0) + 1; item.idempotencyKey ||= item.id;
    claimed = item;
    break;
  }
  // Các job due còn lại giãn lại theo spacing toàn cục (hoặc riêng nếu không
  // điều phối) để hai worker không burst khi cùng poll.
  const restSpacingSec = limits?.spacingSec || st.spacingMin || 45;
  due.filter(q => q !== claimed && q.status === 'pending').forEach((item, i) => {
    if ((item.retryAt || 0) > now()) return;
    item.scheduledAt = now() + restSpacingSec * 1000 * (i + 1);
    item.retryAt = 0;
  });
  return { items: claimed ? [claimed] : [], coordination: ctx ? coordinationStatus(ctx) : null };
}

/* Verify token FB: đổi System User/user token sang Page token qua /me/accounts,
   kiểm tra quyền pages_manage_engagement khi Graph trả danh sách quyền. */
function fbGraphIdFrom(value) {
  const raw = String(value || '').trim();
  if (/^\d+$/.test(raw)) return raw;
  const queryId = raw.match(/[?&](?:id|page_id)=([0-9]{5,})/i)?.[1];
  if (queryId) return queryId;
  const pathId = raw.match(/facebook\.com\/(?:pages\/[^/?#]+\/|profile\.php\?id=)?([0-9]{5,})(?:[/?#]|$)/i)?.[1];
  return pathId || '';
}
function fbUsernameFrom(value) {
  const raw = String(value || '').trim();
  const match = raw.match(/facebook\.com\/([A-Za-z0-9.]+)(?:[/?#]|$)/i);
  const username = match?.[1] || '';
  return /^(pages|profile\.php|share|watch|groups|events|people)$/i.test(username) ? '' : username;
}
function fbPageHint(hint) {
  if (hint && typeof hint === 'object') {
    return {
      graphId: fbGraphIdFrom(hint.graphId) || fbGraphIdFrom(hint.url) || fbGraphIdFrom(hint.name),
      username: fbUsernameFrom(hint.url),
      name: String(hint.name || '').trim(),
    };
  }
  const raw = String(hint || '').trim();
  return { graphId: fbGraphIdFrom(raw), username: fbUsernameFrom(raw), name: raw };
}
async function verifyFbToken(plainToken, hint = '') {
  const pageHint = fbPageHint(hint);
  if (!pageHint.graphId && pageHint.username) {
    try {
      const nodeR = await graphFetch('https://graph.facebook.com/v21.0/' + encodeURIComponent(pageHint.username) + '?fields=id,name&access_token=' + encodeURIComponent(plainToken));
      const node = await nodeR.json();
      if (nodeR.ok && node?.id) pageHint.graphId = String(node.id);
    } catch { /* không resolve được username thì match tên trong /me/accounts */ }
  }
  const meR = await graphFetch('https://graph.facebook.com/v21.0/me?fields=id,name&access_token=' + encodeURIComponent(plainToken));
  const me = await meR.json();
  if (!meR.ok || me.error) return { error: 'Token không đạt: ' + (me.error?.message || meR.status) };
  try {
    // Phân trang /me/accounts: quy mô ~80 Page, BM có thể >100 Page nên
    // limit=100 trang đầu không đủ. Chỉ follow paging.next trên graph.facebook.com.
    let accUrl = 'https://graph.facebook.com/v21.0/me/accounts?fields=id,name,access_token,tasks&limit=100&access_token=' + encodeURIComponent(plainToken);
    const pages = [];
    for (let hop = 0; hop < 10 && accUrl; hop++) {
      const accR = await graphFetch(accUrl);
      const acc = await accR.json();
      if (acc?.error && acc.error.code !== 100)
        return { error: 'Không đọc được danh sách Page của token: ' + (acc.error.message || accR.status) };
      if (Array.isArray(acc?.data)) pages.push(...acc.data.filter(x => x.access_token));
      const next = acc?.paging?.next;
      accUrl = next && /^https:\/\/graph\.facebook\.com\//.test(next) ? next : '';
      // Đã thấy Page cần tìm thì dừng phân trang sớm; Graph ID luôn ưu tiên trước tên.
      if (pageHint.graphId && pages.some(x => String(x.id) === pageHint.graphId)) break;
      if (!pageHint.graphId && pageHint.name && pages.some(x => String(x.name || '').trim().toLowerCase() === pageHint.name.toLowerCase())) break;
    }
    if (pages.length) {
      const pick = (pageHint.graphId && pages.find(x => String(x.id) === pageHint.graphId))
        || (!pageHint.graphId && pageHint.name && pages.find(x => String(x.name || '').trim().toLowerCase() === pageHint.name.toLowerCase()))
        || (!pageHint.graphId && !pageHint.name && pages.length === 1 ? pages[0] : null);
      if (!pick) return { error: pageHint.graphId
        ? `Token không có quyền truy cập Page Graph ID ${pageHint.graphId}. Kiểm tra Page đã được cấp cho người dùng hệ thống/app tạo token và có quyền quản lý nội dung/bình luận, rồi tạo lại token.`
        : 'Token quản lý nhiều Page — nhập Graph ID Page cần dùng vào ô Link Page/Graph ID.' };
      if (Array.isArray(pick.tasks) && pick.tasks.length && !pick.tasks.some(t => /MODERATE|CREATE_CONTENT|MANAGE/.test(t)))
        return { error: 'Page token thiếu quyền đăng/bình luận (tasks: ' + pick.tasks.join(',') + ')' };
      return { id: pick.id, name: pick.name, token: pick.access_token };
    }
  } catch { /* /me/accounts không dùng được với Page token -> kiểm tra permissions dưới */ }
  try {
    const pR = await graphFetch('https://graph.facebook.com/v21.0/me/permissions?access_token=' + encodeURIComponent(plainToken));
    const pJ = await pR.json();
    if (pJ?.error) return { error: 'Không kiểm tra được quyền token: ' + (pJ.error.message || pR.status) };
    const granted = Array.isArray(pJ?.data) ? pJ.data.filter(x => x.status === 'granted').map(x => x.permission) : [];
    if (!granted.includes('pages_manage_engagement'))
      return { error: 'Token thiếu quyền pages_manage_engagement' };
  } catch (e) { return { error: 'Không kiểm tra được quyền token: ' + String(e.message || e) }; }
  if (pageHint.graphId && String(me.id) !== pageHint.graphId)
    return { error: `Token không thuộc Page Graph ID ${pageHint.graphId}. Kiểm tra lại Page đã cấp cho người dùng hệ thống/app tạo token.` };
  return { id: me.id, name: me.name, token: plainToken };
}

/* ---------- helper quy mô lớn ---------- */
function addBankLines(st, text) {
  const seen = new Set(st.bank.map(x => x.text));
  let added = 0;
  for (const t of String(text || '').split('\n').map(x => x.trim().slice(0, 500)).filter(Boolean)) {
    if (st.bank.length >= MAX_BANK) break;
    if (!seen.has(t)) {
      seen.add(t);
      st.bank.push({ id: id(), text: t, enabled: true, used: false, createdAt: now(), updatedAt: now(), usedAt: 0 });
      added++;
    }
  }
  return added;
}
const dupGraphId = (st, graphId, exceptId) => graphId
  ? st.pages.find(p => p.id !== exceptId && String(p.graphId || '') === String(graphId)) : null;


/* ---------- đổi mật khẩu + admin OTP email ---------- */
const ADMIN_OTP_MS = 5 * 60e3;
const ADMIN_OTP_MAX_ATTEMPTS = 5;
const otpHash = (email, challengeId, otp, exp, purpose = 'admin-login') =>
  crypto.createHmac('sha256', authSecret()).update(`${purpose}|${email}|${challengeId}|${otp}|${exp}`).digest('hex');
function mailConfigured() {
  return !!(mailSenderOverride
    || (envValue('BREVO_API_KEY') && envValue('BREVO_OTP_FROM'))
    || (envValue('RESEND_API_KEY') && envValue('ADMIN_OTP_FROM')));
}
function safeMailError(e) {
  const raw = String(e?.safeDetail || e?.message || e || 'Mail delivery failed');
  return raw
    .replace(/re_[A-Za-z0-9_-]+/g, '<redacted>')
    .replace(/xkeysib-[A-Za-z0-9_-]+/g, '<redacted>')
    .replace(/Bearer\s+\S+/gi, 'Bearer <redacted>')
    .replace(/\b\d{6}\b/g, '<otp>')
    .replace(/[\r\n]+/g, ' ')
    .slice(0, 240);
}
async function sendAdminOtpEmail(email, otp, purpose = 'admin-login') {
  if (mailSenderOverride) return mailSenderOverride(email, otp, purpose);
  const subject = purpose === 'password-reset' ? 'Mã đặt lại mật khẩu' : 'Mã xác thực đăng nhập';
  const text = purpose === 'password-reset'
    ? `Mã đặt lại mật khẩu của bạn là ${otp}. Mã hết hạn sau 5 phút và chỉ dùng một lần. Nếu bạn không yêu cầu, hãy bỏ qua email này.`
    : `Mã xác thực của bạn là ${otp}. Mã hết hạn sau 5 phút. Nếu bạn không đăng nhập, hãy đổi mật khẩu ngay.`;
  // Brevo xác thực 1 email gửi (không cần domain) nên gửi được tới mọi admin;
  // Resend onboarding@resend.dev chỉ gửi về email chủ tài khoản Resend.
  const providers = [];
  if (envValue('BREVO_API_KEY') && envValue('BREVO_OTP_FROM')) providers.push({
    name: 'brevo', url: 'https://api.brevo.com/v3/smtp/email',
    headers: { 'api-key': envValue('BREVO_API_KEY'), 'Content-Type': 'application/json', accept: 'application/json' },
    body: { sender: { email: envValue('BREVO_OTP_FROM'), name: 'Auto Comment Livestream' }, to: [{ email }], subject, textContent: text },
  });
  if (envValue('RESEND_API_KEY') && envValue('ADMIN_OTP_FROM')) providers.push({
    name: 'resend', url: 'https://api.resend.com/emails',
    headers: { Authorization: `Bearer ${envValue('RESEND_API_KEY')}`, 'Content-Type': 'application/json' },
    body: { from: envValue('ADMIN_OTP_FROM'), to: [email], subject, text },
  });
  let lastErr = null;
  for (const provider of providers) {
    let r;
    try {
      r = await doFetch(provider.url, {
        method: 'POST', headers: provider.headers,
        body: JSON.stringify(provider.body),
        signal: AbortSignal.timeout(10000),
      });
    } catch (e) {
      lastErr = Error('Không gửi được email OTP');
      lastErr.safeDetail = `provider=${provider.name}; network=${e?.cause?.code || e?.name || 'fetch_failed'}`;
      continue;
    }
    if (r.ok) return;
    let detail = '';
    try {
      const body = await r.json();
      detail = [body?.name, body?.code, body?.message].filter(Boolean).join(': ');
    } catch {
      try { detail = await r.text(); } catch { /* body không đọc được */ }
    }
    lastErr = Error('Không gửi được email OTP');
    lastErr.safeDetail = safeMailError(`provider=${provider.name}; status=${r.status}; ${detail || 'request_rejected'}`);
  }
  throw lastErr || Error('Chưa cấu hình dịch vụ gửi email OTP');
}
function passwordAttemptState(s, key) {
  const att = s.loginAttempts[key];
  return att?.lockedUntil > now() ? att : null;
}
function recordPasswordFailure(s, key) {
  const a = s.loginAttempts[key] ||= { count: 0, windowStart: now(), lockedUntil: 0 };
  if (a.windowStart < now() - 15 * 60e3) { a.count = 0; a.windowStart = now(); }
  a.count++;
  if (a.count >= 5) { a.lockedUntil = now() + 15 * 60e3; a.count = 0; a.windowStart = now(); }
  return a;
}

function sanitizedSnapshot(s) {
  const users = {};
  for (const [email, user] of Object.entries(s.users || {})) {
    const { hash, ...safe } = user || {};
    users[email] = { ...safe, hasPassword: !!hash };
  }
  const data = {};
  for (const [email, workspace] of Object.entries(s.data || {})) {
    data[email] = {};
    for (const key of ['fb', 'tiktok']) {
      const st = workspace?.[key]; if (!st) continue;
      const { geminiApiKey, queue, logs, transcripts, recentChunkIds, ...safe } = st;
      data[email][key] = {
        ...structuredClone(safe),
        geminiConfigured: !!geminiApiKey,
        geminiKeyLast4: st.geminiKeyLast4 || '',
        pages: (st.pages || []).map(pg => {
          const { token, ...safePage } = pg;
          return { ...structuredClone(safePage), hasToken: !!token, tokenLast4: pg.tokenLast4 || '' };
        }),
      };
    }
  }
  return { users, data };
}
function snapshotSummary(before, after) {
  const count = snap => ({
    accounts: Object.keys(snap.users || {}).length,
    pages: Object.values(snap.data || {}).flatMap(w => ['fb','tiktok'].flatMap(k => w?.[k]?.pages || [])).length,
    bank: Object.values(snap.data || {}).flatMap(w => ['fb','tiktok'].flatMap(k => w?.[k]?.bank || [])).length,
    rules: Object.values(snap.data || {}).flatMap(w => ['fb','tiktok'].flatMap(k => w?.[k]?.rules || [])).length,
  });
  const a = count(before), b = count(after);
  return Object.keys(a).map(k => `${k}: ${a[k]} -> ${b[k]}`).join('; ');
}
function saveAdminVersion(s, actor, action, target = '', summary = '') {
  s.adminVersions ||= [];
  const snapshot = sanitizedSnapshot(s);
  const version = {
    id: id(), at: now(), actor: maskEmail(actor), action,
    target: String(target || '').slice(0, 200),
    summary: String(summary || 'Bản trước khi chỉnh sửa').slice(0, 500),
    snapshot,
  };
  s.adminVersions.unshift(version);
  s.adminVersions = s.adminVersions.slice(0, 200);
  return version;
}
function restoreSnapshot(s, snapshot) {
  const currentUsers = s.users || {};
  const currentData = s.data || {};
  const nextUsers = {};
  for (const [email, user] of Object.entries(snapshot.users || {})) {
    const { hasPassword, ...safe } = user || {};
    nextUsers[email] = { ...safe, ...(currentUsers[email]?.hash ? { hash: currentUsers[email].hash } : {}) };
  }
  for (const [email, user] of Object.entries(currentUsers)) {
    if (!nextUsers[email] && ACCOUNTS[email]) nextUsers[email] = user;
  }
  const nextData = {};
  for (const [email, workspace] of Object.entries(snapshot.data || {})) {
    nextData[email] = {};
    for (const key of ['fb', 'tiktok']) {
      const snapStream = workspace?.[key]; if (!snapStream) continue;
      const currentStream = currentData[email]?.[key] || {};
      const currentPages = new Map((currentStream.pages || []).map(pg => [pg.id, pg]));
      const { geminiConfigured, ...safeStream } = structuredClone(snapStream);
      nextData[email][key] = {
        ...safeStream,
        geminiApiKey: currentStream.geminiApiKey || '',
        geminiKeyLast4: currentStream.geminiKeyLast4 || snapStream.geminiKeyLast4 || '',
        queue: currentStream.queue || [], logs: currentStream.logs || [],
        transcripts: currentStream.transcripts || [], recentChunkIds: currentStream.recentChunkIds || [],
        pages: (snapStream.pages || []).map(pg => {
          const { hasToken, ...safePage } = pg;
          const currentPage = currentPages.get(pg.id);
          return { ...safePage, token: currentPage?.token || '', tokenLast4: currentPage?.tokenLast4 || pg.tokenLast4 || '' };
        }),
      };
    }
  }
  s.users = nextUsers;
  s.data = nextData;
  for (const email of Object.keys(effectiveAccounts(s))) ws(s, email);
}

function adminStreamSummary(st) {
  const ai = geminiKeyInfo(st);
  return {
    platform: st.platform, runState: st.runState, mode: st.mode,
    liveUrl: st.liveUrl || '', liveTitle: st.liveTitle || '', liveObjectId: st.liveObjectId || '', liveSavedAt: st.liveSavedAt || 0,
    bankUpdatedAt: st.bankUpdatedAt || 0, savedAt: st.savedAt || {},
    pages: (st.pages || []).map(pg => ({
      id: pg.id, name: pg.name, graphId: pg.graphId || '', username: pg.username || '',
      enabled: !!pg.enabled, verificationStatus: pg.verificationStatus || '', personaKnowledge: pg.personaKnowledge || '', personaSpelling: pg.personaSpelling || '', personaProfile: pg.personaProfile || '', personaNotes: pg.personaNotes || '', personaVoice: pg.personaVoice || '', personaTypingStyle: pg.personaTypingStyle || '',
      hasToken: !!pg.token, tokenLast4: pg.tokenLast4 || '', sentCount: pg.sentCount || 0, updatedAt: pg.updatedAt || pg.verifiedAt || 0, verifiedAt: pg.verifiedAt || 0,
    })),
    bank: {
      total: (st.bank || []).length,
      enabled: (st.bank || []).filter(x => x.enabled !== false).length,
      used: (st.bank || []).filter(x => x.used).length,
      items: (st.bank || []).slice(0, 200).map(x => ({ id: x.id, text: x.text, enabled: x.enabled !== false, used: !!x.used, updatedAt: x.updatedAt || x.createdAt || 0 })),
    },
    queue: (st.queue || []).filter(q => ['pending', 'dispatching'].includes(q.status)).slice(0, 100)
      .map(q => ({ id: q.id, text: q.text, status: q.status, pageName: q.pageName || '', scheduledAt: q.scheduledAt || 0, source: q.source || '', qc: q.qc || null })),
    logs: (st.logs || []).slice(0, 100).map(x => ({ id: x.id, at: x.at, level: x.level, message: x.message })),
    settings: { serviceFocus: normalizeServiceFocus(st.serviceFocus), serviceFocusList: normalizeServiceFocusList(st.serviceFocusList, st.serviceFocus), geminiPrompt: normalizeGeminiPrompt(st.geminiPrompt), bankRatio: st.bankRatio, spacingMin: st.spacingMin, spacingMax: st.spacingMax, hourlyLimit: st.hourlyLimit, pendingCancelAfterSec: normalizePendingCancelAfterSec(st.pendingCancelAfterSec), autoChunkSec: st.autoChunkSec, commentsPerTranscript: st.commentsPerTranscript, autoCommentsPerChunk: st.autoCommentsPerChunk, defaultPersonaKnowledge: st.defaultPersonaKnowledge || 'low', defaultPersonaSpelling: st.defaultPersonaSpelling || 'natural' },
    rules: (st.rules || []).map(r => ({ id: r.id, fromText: r.fromText, toText: r.toText, toVariants: r.toVariants || [], enabled: r.enabled !== false, updatedAt: r.updatedAt || 0 })),
    gemini: { configured: ai.configured, source: ai.source, last4: ai.last4, model: ai.model },
  };
}
function adminOverview(s) {
  return {
    accounts: Object.keys(effectiveAccounts(s)).sort().map(email => {
      const w = ws(s, email);
      return {
        email, maskedEmail: maskEmail(email), role: accountRole(s, email), disabled: !!s.users[email]?.disabled,
        hasPassword: !!s.users[email]?.hash, createdAt: s.users[email]?.createdAt || 0,
        updatedAt: s.users[email]?.updatedAt || s.users[email]?.createdAt || 0,
        passwordChangedAt: s.users[email]?.passwordChangedAt || 0,
        sessionsRevokedBefore: s.users[email]?.sessionsRevokedBefore || 0,
        fb: adminStreamSummary(w.fb), tiktok: adminStreamSummary(w.tiktok),
      };
    }),
    mailConfigured: mailConfigured(), audit: (s.adminAudit || []).slice(0, 200), versions: (s.adminVersions || []).map(v => ({ id: v.id, at: v.at, actor: v.actor, action: v.action, target: v.target, summary: v.summary })),
  };
}

/* ---------- handler ---------- */
// Dừng khẩn cấp đi đường ưu tiên ngoài mutex: tự load -> ghi có điều kiện ETag,
// xung đột thì load lại và ghi lại (tối đa 10 lần), không trả lỗi "hãy thử lại"
// chỉ vì trùng lúc tiến trình khác đang ghi. Nếu một comment đã claim và đang
// gọi Graph trước thời điểm dừng thì lượt đó không thu hồi được; mọi pending
// còn lại bị huỷ và dispatch sau đó bị chặn bởi runState='stopped'.
async function emergencyStop(req, res, b) {
  const send = (code, obj) => {
    res.writeHead(code, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(obj));
  };
  if (!authSecret()) return send(503, { error: 'Chưa cấu hình AUTH_SECRET/TOKEN_KEY trên server' });
  let lastErr = null;
  for (let attempt = 0; attempt < 10; attempt++) {
    try {
      const s = await load();
      normalizeState(s);
      const sess = auth(req, s);
      if (!sess) return send(401, { error: 'Chưa đăng nhập' });
      const w = ws(s, sess.email);
      const st = w[b.stream === 'tiktok' ? 'tiktok' : 'fb'];
      stopTool(st);
      releaseCoordinationForAccount(s, sess.email, streamCoordinationKey(st), st.platform);
      let cancelled = 0;
      for (const q of st.queue) if (q.status === 'pending') {
        cancelPendingComment(st, q, now(), 'Dừng khẩn cấp — hủy comment, không mất lượt Page'); cancelled++;
      }
      log(st, 'warn', `TẮT TOOL: đã huỷ ${cancelled} comment chờ gửi, worker nghe host tắt theo tool`);
      pruneAll(s);
      await save(s); // ghi có điều kiện ETag; xung đột -> vòng lặp load lại
      return send(200, { ok: true, emergencyStop: true, cancelled, fb: pubStream(w.fb, coordOpts(s, sess.email)), tiktok: pubStream(w.tiktok, coordOpts(s, sess.email)) });
    } catch (e) {
      lastErr = e;
      if (!isStateConflict(e)) break;
      await new Promise(r => setTimeout(r, 30 + Math.random() * 120));
    }
  }
  return send(500, { error: 'Dừng khẩn cấp chưa ghi được state: ' + String(lastErr?.message || lastErr) });
}
export default async function handler(req, res) {
  let parsedBody;
  if (req.method === 'POST') {
    let raw = ''; for await (const c of req) raw += c;
    try { parsedBody = raw ? JSON.parse(raw) : {}; } catch { parsedBody = {}; }
    if (parsedBody.action === 'setRun' && parsedBody.state === 'stopped')
      return emergencyStop(req, res, parsedBody);
  }
  return withLock(() => runWithConflictRetry(req, res, parsedBody));
}

// Action được phép chạy lại khi ghi state xung đột ETag (xem ghi chú ở withLock).
const REPLAY_SAFE_ACTIONS = new Set([
  'logout', 'logoutAll', 'saveSession', 'saveSettings', 'saveBankSettings', 'saveServiceFocus', 'saveGeminiPrompt',
  'addPage', 'togglePage', 'deletePage', 'saveBank', 'resetBank',
  'deleteQueue', 'clearDone', 'updatePage', 'verifyPage', 'removeToken',
  'saveAutoSettings', 'saveAiSettings', 'saveRule', 'deleteRule', 'previewNormalize',
  'updateBank', 'deleteBank', 'updateQueue', 'clearLogs',
  'workerConfig', 'workerHeartbeat', 'workerTranscript', 'workerPoll', 'workerAck', 'workerPeek',
  'addPages', 'bulkPages', 'bulkBank',
]);
async function runWithConflictRetry(req, res, parsedBody) {
  const replaySafe = req.method === 'GET' || REPLAY_SAFE_ACTIONS.has(parsedBody?.action);
  const maxAttempts = replaySafe ? 4 : 1;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    // Chặn response của lượt chạy: chỉ ghi ra thật khi không cần chạy lại,
    // tránh client nhận 409 của lượt xung đột rồi lại nhận response lượt sau.
    let status = 0, headers = {}, body = '';
    const capture = {
      writeHead(code, h = {}) { status = code; headers = h; },
      end(chunk = '') { body += chunk; },
    };
    await runHandler(req, capture, parsedBody);
    let retryable = false;
    if (status === 409 && attempt < maxAttempts) {
      try { retryable = JSON.parse(body)?.retryable === true; } catch { /* không phải JSON */ }
    }
    if (!retryable) {
      res.writeHead(status || 500, headers);
      res.end(body);
      return;
    }
    await new Promise(r => setTimeout(r, 30 + Math.random() * 120));
  }
}

async function runHandler(req, res, parsedBody) {
  const send = (code, obj, headers = {}) => {
    res.writeHead(code, { 'Content-Type': 'application/json', ...headers });
    res.end(JSON.stringify(obj));
  };
  try {
    if (!authSecret()) return send(503, { error: 'Chưa cấu hình AUTH_SECRET/TOKEN_KEY trên server' });
    const s = await load();
    const migrated = normalizeState(s);
    const url = new URL(req.url || '/', 'http://localhost');
    const saveState = () => save(s);

    // Vercel Cron: GET /api/app?cron=dispatchDue + Authorization: Bearer $CRON_SECRET
    const cronSecret = process.env.CRON_SECRET;
    const bearer = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
    if (url.searchParams.get('cron') || (cronSecret && safeEq(bearer, cronSecret) && req.method === 'GET' && !req.headers.cookie)) {
      if (!cronSecret) return send(503, { error: 'Chưa cấu hình CRON_SECRET' });
      if (!safeEq(bearer, cronSecret)) return send(403, { error: 'cron secret sai' });
      const summary = {};
      for (const email of new Set([...Object.keys(effectiveAccounts(s)), ...Object.keys(s.data)])) {
        const w = ws(s, email);
        summary[email] = {
          fb: (await dispatchDue(w.fb, { save: saveState, ...coordOpts(s, email) })).dispatched || 0,
          tiktok: 'worker-poll', // TikTok không dispatch từ cron, worker tự pull
        };
      }
      pruneAll(s); await save(s);
      return send(200, { ok: true, cron: 'dispatchDue', summary });
    }

    if (req.method === 'GET') {
      const sess = auth(req, s);
      if (!sess) { if (migrated) await save(s); return send(200, { authed: false }); }
      const w = ws(s, sess.email);
      if (migrated) await save(s);
      return send(200, { authed: true, email: sess.email, role: accountRole(s, sess.email), otpVerified: sess.authLevel === 'otp', passwordChangedAt: s.users[sess.email]?.passwordChangedAt || 0, accountUpdatedAt: s.users[sess.email]?.updatedAt || s.users[sess.email]?.createdAt || 0, fb: pubStream(w.fb, coordOpts(s, sess.email)), tiktok: pubStream(w.tiktok, coordOpts(s, sess.email)) });
    }

    const b = parsedBody ?? {};

    if (b.action === 'cronDispatch') { // gọi tay/cron ngoài bằng header hoặc secret
      if (!cronSecret) return send(503, { error: 'Chưa cấu hình CRON_SECRET' });
      if (!safeEq(bearer, cronSecret) && !safeEq(b.secret, cronSecret)) return send(403, { error: 'cron secret sai' });
      const summary = {};
      for (const email of new Set([...Object.keys(effectiveAccounts(s)), ...Object.keys(s.data)])) {
        const w = ws(s, email);
        summary[email] = { fb: (await dispatchDue(w.fb, { save: saveState, ...coordOpts(s, email) })).dispatched || 0 };
      }
      pruneAll(s); await save(s);
      return send(200, { ok: true, cron: 'dispatchDue', summary });
    }

    if (b.action === 'login') {
      const email = String(b.email || '').toLowerCase().trim();
      const ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || 'unknown';
      const key = `${email}|${ip}`;
      const att = s.loginAttempts[key];
      if (att?.lockedUntil > now()) {
        return send(429, { error: 'Đăng nhập sai quá nhiều lần, thử lại sau ít phút', retryAfterSec: Math.ceil((att.lockedUntil - now()) / 1000) });
      }
      const failLogin = async (code, error) => {
        const a = s.loginAttempts[key] ||= { count: 0, windowStart: now(), lockedUntil: 0 };
        if (a.windowStart < now() - 15 * 60e3) { a.count = 0; a.windowStart = now(); }
        a.count++;
        if (a.count >= 5) { a.lockedUntil = now() + 15 * 60e3; a.count = 0; a.windowStart = now(); }
        await save(s);
        return send(a.lockedUntil > now() ? 429 : code, { error });
      };
      if (!accountRole(s, email)) return failLogin(403, 'Email chưa được cấp tài khoản');
      if (s.users[email]?.disabled) return failLogin(403, 'Tài khoản đã bị khóa');
      let dirty = migrated;
      if (!s.users[email]?.hash) {
        // Mã kích hoạt đặt mật khẩu lần đầu (patch Claude P0): chỉ bắt buộc khi SETUP_CODE đã cấu hình
        if ((process.env.SETUP_CODE || process.env.VERCEL) && !safeEq(b.setupCode, process.env.SETUP_CODE)) return failLogin(403, 'Mã kích hoạt chưa đúng/chưa cấu hình SETUP_CODE');
        if (!b.password || b.password.length < 6) return send(400, { error: 'Lần đầu: tự đặt mật khẩu từ 6 ký tự' });
        s.users[email] = { hash: hashPassword(b.password), createdAt: now() };
        ws(s, email); dirty = true;
      } else {
        const v = verifyPassword(b.password || '', s.users[email].hash);
        if (!v.ok) return failLogin(403, 'Sai mật khẩu');
        if (v.legacy) { s.users[email].hash = hashPassword(b.password); dirty = true; } // migrate hash cũ
      }
      if (s.loginAttempts[key]) { delete s.loginAttempts[key]; dirty = true; }
      if (accountRole(s, email) === 'admin') {
        if (!mailConfigured()) {
          if (dirty) await save(s);
          return send(503, { error: 'Chưa cấu hình dịch vụ gửi email OTP cho tài khoản quản trị', otpSetupRequired: true });
        }
        const otp = String(crypto.randomInt(0, 1000000)).padStart(6, '0');
        const challengeId = id();
        const exp = now() + ADMIN_OTP_MS;
        s.adminOtp[email] = { challengeId, hash: otpHash(email, challengeId, otp, exp), exp, attempts: 0, createdAt: now() };
        await save(s);
        try { await sendAdminOtpEmail(email, otp); }
        catch (e) {
          delete s.adminOtp[email];
          auditAdmin(s, email, 'email_otp_login_send_failed', maskEmail(email), safeMailError(e));
          console.error('[otp-mail]', safeMailError(e));
          await save(s);
          return send(503, { error: 'Không gửi được email OTP, kiểm tra cấu hình dịch vụ gửi mail' });
        }
        return send(200, { ok: true, email, otpRequired: true, challengeId, expiresInSec: ADMIN_OTP_MS / 1000 });
      }
      if (dirty) await save(s);
      return send(200, { ok: true, email }, {
        'Set-Cookie': `session=${encodeURIComponent(makeSession(email))}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=43200`,
      });
    }


    if (b.action === 'adminPasswordlessRequest' || b.action === 'emailOtpLoginRequest') {
      const email = String(b.email || '').toLowerCase().trim();
      const ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || 'unknown';
      const challengeId = id();
      const generic = { ok: true, challengeId, expiresInSec: ADMIN_OTP_MS / 1000,
        message: 'Nếu email thuộc tài khoản, mã OTP đăng nhập đã được gửi. Mã hết hạn sau 5 phút.',
        ...(mailConfigured() ? {} : { mailSetupRequired: true }) };
      const emailKey = `admin-passwordless|${email}|${ip}`;
      const ipKey = `admin-passwordless-ip|${ip}`;
      if (passwordAttemptState(s, emailKey) || passwordAttemptState(s, ipKey)) return send(200, generic);
      recordPasswordFailure(s, emailKey);
      recordPasswordFailure(s, ipKey);
      const eligible = !!accountRole(s, email) && !s.users[email]?.disabled;
      if (!eligible || !mailConfigured()) { await save(s); return send(200, generic); }
      const otp = String(crypto.randomInt(0, 1000000)).padStart(6, '0');
      const exp = now() + ADMIN_OTP_MS;
      s.adminOtp[email] = { challengeId, hash: otpHash(email, challengeId, otp, exp), exp, attempts: 0, createdAt: now(), method: 'passwordless' };
      auditAdmin(s, email, 'email_otp_login_requested', maskEmail(email), `role=${accountRole(s, email)}`);
      await save(s);
      try { await sendAdminOtpEmail(email, otp); }
      catch (e) {
        delete s.adminOtp[email];
        auditAdmin(s, email, 'email_otp_login_send_failed', maskEmail(email), safeMailError(e));
        console.error('[otp-mail]', safeMailError(e));
        await save(s);
      }
      return send(200, generic);
    }

    if (b.action === 'forgotPasswordRequest') {
      const email = String(b.email || '').toLowerCase().trim();
      const ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || 'unknown';
      const challengeId = id();
      const generic = { ok: true, challengeId, expiresInSec: ADMIN_OTP_MS / 1000,
        message: 'Nếu email thuộc tài khoản, mã OTP đã được gửi. Mã hết hạn sau 5 phút.',
        ...(mailConfigured() ? {} : { mailSetupRequired: true }) };
      const emailKey = `forgot-password|${email}|${ip}`;
      const ipKey = `forgot-password-ip|${ip}`;
      if (passwordAttemptState(s, emailKey) || passwordAttemptState(s, ipKey)) return send(200, generic);
      recordPasswordFailure(s, emailKey);
      recordPasswordFailure(s, ipKey);
      const eligible = !!accountRole(s, email) && !s.users[email]?.disabled && !!s.users[email]?.hash;
      if (!eligible || !mailConfigured()) { await save(s); return send(200, generic); }
      const otp = String(crypto.randomInt(0, 1000000)).padStart(6, '0');
      const exp = now() + ADMIN_OTP_MS;
      s.passwordResetOtp[email] = { challengeId, hash: otpHash(email, challengeId, otp, exp, 'password-reset'), exp, attempts: 0, createdAt: now() };
      auditAdmin(s, email, 'password_reset_otp_requested', maskEmail(email), 'OTP email requested');
      await save(s);
      try { await sendAdminOtpEmail(email, otp, 'password-reset'); }
      catch (e) {
        delete s.passwordResetOtp[email];
        auditAdmin(s, email, 'password_reset_otp_send_failed', maskEmail(email), safeMailError(e));
        console.error('[otp-mail]', safeMailError(e));
        await save(s);
      }
      return send(200, generic);
    }

    if (b.action === 'forgotPasswordReset') {
      const email = String(b.email || '').toLowerCase().trim();
      const ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || 'unknown';
      const key = `forgot-password-reset|${email}|${ip}`;
      const genericError = 'Mã OTP không hợp lệ hoặc đã hết hạn. Hãy yêu cầu mã mới.';
      if (passwordAttemptState(s, key)) return send(429, { error: 'Thử đặt lại mật khẩu quá nhiều lần, thử lại sau ít phút' });
      const newPassword = String(b.newPassword || '');
      const confirmPassword = String(b.confirmPassword || '');
      if (newPassword.length < 8) return send(400, { error: 'Mật khẩu mới cần từ 8 ký tự' });
      if (newPassword !== confirmPassword) return send(400, { error: 'Mật khẩu mới nhập lại chưa khớp' });
      const ch = s.passwordResetOtp[email];
      const failReset = async (code = 403) => {
        const a = recordPasswordFailure(s, key);
        await save(s);
        return send(a.lockedUntil > now() ? 429 : code, { error: genericError });
      };
      if (!accountRole(s, email) || s.users[email]?.disabled || !ch || ch.challengeId !== String(b.challengeId || ''))
        return failReset();
      if (ch.exp <= now()) { delete s.passwordResetOtp[email]; return failReset(); }
      if ((ch.attempts || 0) >= ADMIN_OTP_MAX_ATTEMPTS) { delete s.passwordResetOtp[email]; return failReset(429); }
      const got = Buffer.from(otpHash(email, ch.challengeId, String(b.otp || '').trim(), ch.exp, 'password-reset'));
      const expHash = Buffer.from(ch.hash || '');
      if (got.length !== expHash.length || !crypto.timingSafeEqual(got, expHash)) {
        ch.attempts = (ch.attempts || 0) + 1;
        if (ch.attempts >= ADMIN_OTP_MAX_ATTEMPTS) delete s.passwordResetOtp[email];
        return failReset();
      }
      const changedAt = now();
      s.users[email] = { ...(s.users[email] || {}), hash: hashPassword(newPassword), passwordChangedAt: changedAt, updatedAt: changedAt, sessionsRevokedBefore: changedAt + 1 };
      delete s.passwordResetOtp[email];
      delete s.adminOtp[email];
      for (const attemptKey of Object.keys(s.loginAttempts)) {
        if (attemptKey.startsWith(`${email}|`) || attemptKey.startsWith(`change-password|${email}|`) || attemptKey.startsWith(`forgot-password|${email}|`) || attemptKey.startsWith(`forgot-password-reset|${email}|`))
          delete s.loginAttempts[attemptKey];
      }
      auditAdmin(s, email, 'password_reset_email_otp', maskEmail(email), 'Password reset completed; old sessions revoked');
      await save(s);
      return send(200, { ok: true, passwordReset: true, message: 'Đã đặt lại mật khẩu. Hãy đăng nhập bằng mật khẩu mới.' },
        { 'Set-Cookie': 'session=; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=0' });
    }

    if (b.action === 'adminOtpVerify') {
      const email = String(b.email || '').toLowerCase().trim();
      const ch = s.adminOtp[email];
      if (!accountRole(s, email) || s.users[email]?.disabled || !ch || ch.challengeId !== String(b.challengeId || ''))
        return send(403, { error: 'Mã xác thực không hợp lệ' });
      if (ch.exp <= now()) {
        delete s.adminOtp[email]; await save(s);
        return send(403, { error: 'Mã xác thực đã hết hạn, đăng nhập lại để nhận mã mới' });
      }
      if ((ch.attempts || 0) >= ADMIN_OTP_MAX_ATTEMPTS) {
        delete s.adminOtp[email]; await save(s);
        return send(429, { error: 'Nhập sai mã quá nhiều lần, đăng nhập lại để nhận mã mới' });
      }
      const got = Buffer.from(otpHash(email, ch.challengeId, String(b.otp || '').trim(), ch.exp));
      const expHash = Buffer.from(ch.hash || '');
      if (got.length !== expHash.length || !crypto.timingSafeEqual(got, expHash)) {
        ch.attempts = (ch.attempts || 0) + 1;
        if (ch.attempts >= ADMIN_OTP_MAX_ATTEMPTS) delete s.adminOtp[email];
        await save(s);
        return send(403, { error: 'Mã xác thực chưa đúng' });
      }
      const method = ch.method || 'password';
      delete s.adminOtp[email];
      for (const attemptKey of Object.keys(s.loginAttempts)) {
        if (attemptKey.startsWith(`admin-passwordless|${email}|`)) delete s.loginAttempts[attemptKey];
      }
      auditAdmin(s, email, 'email_otp_login', maskEmail(email), `role=${accountRole(s, email)};method=${method}`);
      await save(s);
      return send(200, { ok: true, email }, {
        'Set-Cookie': `session=${encodeURIComponent(makeSession(email, now(), 'otp'))}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=43200`,
      });
    }

    // Worker endpoints (WORKER_KEY): transcript vào, TikTok pull/ack ra
    if (['workerTranscript', 'workerPoll', 'workerAck', 'workerConfig', 'workerHeartbeat', 'workerGeminiTest', 'workerStop', 'workerPeek'].includes(b.action)) {
      if (!safeEq(b.key, process.env.WORKER_KEY)) return send(403, { error: 'worker key sai' });
      const email = String(b.email || '').toLowerCase();
      if (!accountRole(s, email) || s.users[email]?.disabled) return send(403, { error: 'email sai' });
      const st = ws(s, email)[b.stream === 'tiktok' ? 'tiktok' : 'fb'];
      if (b.action === 'workerPeek') {
        // Chỉ đọc cho watcher tự khởi động worker: KHÔNG cập nhật
        // workerLastSeenAt (không làm giả heartbeat), không dispatch, không save.
        return send(200, { ok: true, runState: st.runState, mode: st.mode,
          liveUrl: st.liveUrl || '', liveObjectId: st.liveObjectId || '',
          workerLastSeenAt: st.workerLastSeenAt || 0,
          workerStatus: st.workerStatus || '', workerDesiredState: st.workerDesiredState || st.runState, workerStopRequestedAt: st.workerStopRequestedAt || 0, workerShouldStop: workerShouldStop(st), resetAt: st.resetAt || 0,
          serverNow: now() });
      }
      const config = {
        autoChunkSec: st.autoChunkSec, autoSttEngine: st.autoSttEngine,
        autoCommentsPerChunk: clampCommentLimit(st.autoCommentsPerChunk), commentsPerTranscript: clampCommentLimit(st.commentsPerTranscript), runState: st.runState, workerDesiredState: st.workerDesiredState || st.runState, workerStopRequestedAt: st.workerStopRequestedAt || 0, workerShouldStop: workerShouldStop(st), mode: st.mode,
        geminiConfigured: geminiKeyInfo(st).configured, geminiModel: geminiKeyInfo(st).model,
        resetAt: st.resetAt || 0,
        pending: st.queue.filter(q => q.status === 'pending').length,
        dispatching: st.queue.filter(q => q.status === 'dispatching').length,
        enabledPages: st.pages.filter(pg => pg.enabled).length,
        bankProfile: (() => { const pr = bankStructureProfile(st.bank || []);
          return { total: pr.total, byIntent: pr.byIntent, priceRatio: pr.priceRatio,
            avgWords: pr.avgWords, avgTeencode: pr.avgTeencode, topOpenings: pr.topOpenings }; })(),
        coordination: (() => { const c = coordinationContext(st, coordOpts(s, email)); return c ? coordinationStatus(c) : null; })(),
      };
      if (b.action === 'workerStop') {
        // Dừng khẩn cấp bằng WORKER_KEY (không cần session UI): tạm dừng phiên,
        // huỷ mọi comment chờ gửi để không còn sinh/gửi; giữ cấu hình/kho/Page.
        stopTool(st);
        releaseCoordinationForAccount(s, email, streamCoordinationKey(st), st.platform);
        let cancelled = 0;
        for (const q of st.queue) if (q.status === 'pending') {
          cancelPendingComment(st, q, now(), 'Tắt tool (workerStop) — hủy comment, không mất lượt Page'); cancelled++;
        }
        log(st, 'warn', `TẮT TOOL (workerStop): đã huỷ ${cancelled} comment chờ gửi, worker tắt theo tool`);
        pruneAll(s); await save(s);
        return send(200, { ok: true, runState: st.runState, workerDesiredState: st.workerDesiredState, workerShouldStop: true, mode: st.mode, cancelled,
          pending: st.queue.filter(q => q.status === 'pending').length,
          dispatching: st.queue.filter(q => q.status === 'dispatching').length, config });
      }
      if (b.action === 'workerGeminiTest') {
        // Chẩn đoán bằng WORKER_KEY: ListModels + generateContent mẫu, tuyệt đối
        // không ghi queue/dispatch/gửi live. Chỉ trả model + comment mẫu.
        const result = await testGemini(st, { text: b.text });
        log(st, result.ok ? 'ok' : 'warn', result.ok
          ? `Test Gemini ai-host đạt · model ${result.model} · “${result.comments[0] || ''}”`
          : `Test Gemini chưa đạt · ${result.error || 'lỗi không rõ'}`);
        pruneAll(s); await save(s);
        return send(200, { ok: result.ok, ...result,
          config: { ...config, geminiModel: result.model,
            pending: st.queue.filter(q => q.status === 'pending').length,
            dispatching: st.queue.filter(q => q.status === 'dispatching').length },
          runState: st.runState, mode: st.mode });
      }
      if (b.action === 'workerConfig' || b.action === 'workerHeartbeat') {
        if (workerShouldStop(st)) {
          // Tool đã tắt: trả tín hiệu tắt worker, KHÔNG cập nhật heartbeat
          // (không làm dashboard tưởng worker còn sống).
          st.workerStatus = 'stopped-by-tool';
          pruneAll(s); await save(s);
          return send(200, { ok: true, config: { ...config, runState: 'stopped', workerDesiredState: 'stopped', workerShouldStop: true }, runState: 'stopped', workerDesiredState: 'stopped', workerStopRequestedAt: st.workerStopRequestedAt || 0, workerShouldStop: true, mode: st.mode, liveUrl: st.liveUrl, liveObjectId: st.liveObjectId, resetAt: st.resetAt || 0, dispatched: [] });
        }
        st.workerLastSeenAt = now(); st.workerStatus = String(b.status || 'running').slice(0, 50);
        const heartbeatCtx = coordinationContext(st, coordOpts(s, email));
        if (heartbeatCtx && st.runState === 'running') {
          // Worker còn sống thì gia hạn lease đích của mình sắp hết hạn để hai
          // tài khoản không đổi đích giữa phiên; worker chết/không heartbeat
          // thì lease tự hết hạn và tài khoản kia dùng được.
          for (const page of st.pages.filter(x => x.enabled)) {
            const lease = activeLease(heartbeatCtx, pageCoordKey(page, heartbeatCtx.platform));
            if (lease?.ownerId === heartbeatCtx.ownerId && lease.expiresAt < now() + 2 * 60e3)
              reserveCoordinationPage(heartbeatCtx, page, { itemId: lease.queueItemId || '' });
          }
        }
        // Heartbeat worker = nhịp scheduler thay cron Vercel Hobby (1 lần/ngày):
        // worker đang nghe host thì comment tới giờ được gửi ngay cả khi host
        // im lặng (không có transcript mới) và web đang đóng. Chỉ stream FB;
        // TikTok giữ nguyên cơ chế worker pull/ack, không dispatch từ heartbeat.
        let dispatched = [];
        if (st.platform === 'facebook' && st.runState === 'running') {
          const due = await dispatchDue(st, { save: saveState, ...coordOpts(s, email) });
          dispatched = due.results || [];
        }
        pruneAll(s); await save(s);
        const freshCtx = coordinationContext(st, coordOpts(s, email));
        if (freshCtx) config.coordination = coordinationStatus(freshCtx);
        config.pending = st.queue.filter(q => q.status === 'pending').length;
        return send(200, { ok: true, config, runState: st.runState, workerDesiredState: st.workerDesiredState || st.runState, workerShouldStop: workerShouldStop(st), mode: st.mode, liveUrl: st.liveUrl, liveObjectId: st.liveObjectId, resetAt: st.resetAt || 0, dispatched });
      }
      if (b.action === 'workerTranscript') {
        if (st.runState !== 'running') {
          if (workerShouldStop(st)) {
            // Tắt hẳn: không lưu CC, không heartbeat giả, báo worker tự tắt.
            st.workerStatus = 'stopped-by-tool';
            pruneAll(s); await save(s);
            return send(200, { ok: true, skipped: true, reason: 'stopped', paused: false, transcriptSaved: false, made: [], runState: 'stopped', workerDesiredState: 'stopped', workerShouldStop: true, config: { ...config, runState: 'stopped', workerDesiredState: 'stopped', workerShouldStop: true } });
          }
          // Tạm dừng: không sinh/gửi comment, nhưng vẫn lưu CC mới nhất để
          // dashboard hiện worker đang lấy CC và host đang nói gì.
          st.workerLastSeenAt = now(); st.workerStatus = 'paused-cc';
          if (Number(b.resetAt || 0) >= (st.resetAt || 0) && !isSkippableTranscript(b.text)) {
            st.recentChunkIds = Array.isArray(st.recentChunkIds) ? st.recentChunkIds : [];
            if (!b.chunkId || !st.recentChunkIds.includes(String(b.chunkId))) {
              st.transcripts.unshift({ id: id(), text: String(b.text || '').slice(0, 2000), at: now(), source: 'auto-stt-paused' });
              if (b.chunkId) { st.recentChunkIds.push(String(b.chunkId)); st.recentChunkIds = st.recentChunkIds.slice(-200); }
            }
          }
          pruneAll(s); await save(s);
          return send(200, { ok: true, skipped: true, reason: st.runState, paused: st.runState === 'paused', transcriptSaved: true, made: [], config: { ...config, runState: st.runState } });
        }
        // Transcript sinh trước lần Đặt lại gần nhất là dữ liệu cũ: bỏ,
        // worker sẽ lấy CC từ đoạn live mới nhất sau mốc resetAt.
        if (Number(b.resetAt || 0) < (st.resetAt || 0))
          return send(200, { ok: true, skipped: true, reason: 'stale-reset', made: [], config });
        st.recentChunkIds = Array.isArray(st.recentChunkIds) ? st.recentChunkIds : [];
        if (b.chunkId && st.recentChunkIds.includes(String(b.chunkId)))
          return send(200, { ok: true, duplicate: true, made: [], config });
        if (isSkippableTranscript(b.text)) return send(200, { ok: true, skipped: true, reason: 'skip-empty', made: [], config });
        const recentTranscripts = st.transcripts.slice(0, 4).map(t => t.text);
        st.transcripts.unshift({ id: id(), text: String(b.text || '').slice(0, 2000), at: now(), source: 'auto-stt' });
        // Mỗi chunk/transcript: ngắn sinh 1, dài/nhiều ý sinh 2, trần cấu hình 1–2
        if (b.chunkId) { st.recentChunkIds.push(String(b.chunkId)); st.recentChunkIds = st.recentChunkIds.slice(-200); }
        const made = await genQueue(st, b.text, 'auto-stt', { count: clampCommentLimit(st.autoCommentsPerChunk), recentTranscripts, ...coordOpts(s, email) });
        const due = await dispatchDue(st, { save: saveState, ...coordOpts(s, email) }); // quét cả queue cũ tới giờ
        pruneAll(s); await save(s);
        const freshCtx = coordinationContext(st, coordOpts(s, email));
        if (freshCtx) config.coordination = coordinationStatus(freshCtx);
        config.pending = st.queue.filter(q => q.status === 'pending').length;
        return send(200, { ok: true, made: made.map(m => m.text), dispatched: due.results || [], config });
      }
      if (st.platform !== 'tiktok') return send(400, { error: 'workerPoll/workerAck chỉ cho stream tiktok' });
      if (b.action === 'workerPoll') {
        const claim = claimTikTokJob(st, coordOpts(s, email));
        if (claim.coordination) config.coordination = claim.coordination;
        config.pending = st.queue.filter(q => q.status === 'pending').length;
        config.dispatching = st.queue.filter(q => q.status === 'dispatching').length;
        await save(s);
        return send(200, {
          ok: true, config, runState: st.runState, workerDesiredState: st.workerDesiredState || st.runState, workerShouldStop: workerShouldStop(st), liveUrl: st.liveUrl, dryRun: st.mode !== 'eaa_live',
          items: claim.items.map(q => ({
            id: q.id, text: q.text, pageId: q.pageId, pageName: q.pageName,
            username: q.coordination?.username || tiktokUsername(st.pages.find(pg => pg.id === q.pageId)),
            liveUrl: st.liveUrl, scheduledAt: q.scheduledAt,
            idempotencyKey: q.idempotencyKey, claimId: q.claimId,
            coordination: q.coordination || null,
          })),
        });
      }
      // workerAck
      const item = st.queue.find(q => q.id === b.id);
      if (!item) return send(404, { error: 'không thấy comment' });
      if (item.status === 'sent' || item.status === 'dry_run') { await save(s); return send(200, { ok: true, duplicate: true, status: item.status, externalId: item.externalId }); }
      if (item.status !== 'dispatching') return send(409, { error: 'comment không ở trạng thái đang gửi (status=' + item.status + ')' });
      if (!b.claimId || !item.claimId || b.claimId !== item.claimId) return send(409, { error: 'claim đã hết hạn/đã được worker khác nhận' });
      const ackCtx = coordinationContext(st, coordOpts(s, email));
      const ackPage = st.pages.find(pg => pg.id === item.pageId);
      let result;
      if (b.status === 'needs_review') {
        // Worker đã bấm gửi nhưng không kiểm chứng được: terminal, không tự retry gây trùng
        item.status = 'needs_review'; item.failedAt = now(); item.claimedAt = 0; item.retryAt = 0;
        item.error = String(b.error || 'Đã bấm gửi TikTok nhưng không kiểm chứng được — kiểm tra live trước khi gửi lại tay').slice(0, 500);
        log(st, 'warn', `Comment TikTok needs_review, không tự gửi lại: “${item.text}”`);
        result = { ok: true, needsReview: true };
      } else if (b.dryRun || b.status === 'dry_run') {
        item.status = 'dry_run'; item.sentAt = now(); item.error = ''; item.claimedAt = 0; item.retryAt = 0;
        log(st, 'info', `DRY-RUN · TikTok worker · ${item.pageName}: “${item.text}” (chưa gửi thật)`);
        result = { ok: true, dryRun: true };
      } else if (b.ok) {
        item.status = 'sent'; item.sentAt = now(); item.sentMode = st.mode; item.externalId = String(b.externalId || '');
        item.error = ''; item.claimedAt = 0; item.retryAt = 0;
        const pg = st.pages.find(p => p.id === item.pageId);
        if (pg) { pg.sentCount = (pg.sentCount || 0) + 1; pg.lastUsedAt = now(); pg.lastAssignedAt = Math.max(pg.lastAssignedAt || 0, pg.lastUsedAt); }
        log(st, 'ok', `${st.mode === 'eaa_live' ? 'THẬT' : 'DRY-RUN'} · TikTok worker · ${item.pageName}: “${item.text}”`);
        result = { ok: true };
      } else {
        const workerError = String(b.error || 'Worker gửi lỗi');
        if (ackPage && /chưa đăng nhập|phiên hết hạn|login required|session expired|profile.*(?:login|đăng nhập)/i.test(workerError)) {
          // Profile/session hỏng là lỗi của tài khoản đích, không đốt attempts
          // của comment: tắt tài khoản đó, nhả lease và trả job chờ đích khác.
          ackPage.enabled = false; ackPage.verificationStatus = 'login_required';
          ackPage.tokenError = workerError.slice(0, 500);
          if (ackCtx) releaseCoordinationLease(ackCtx, ackPage);
          item.status = 'pending'; item.pageId = null; item.pageName = ''; item.claimedAt = 0;
          item.claimId = ''; item.claimExpiresAt = 0;
          item.attempts = Math.max(0, (item.attempts || 1) - 1);
          item.retryAt = now() + 1000; item.scheduledAt = Math.max(item.scheduledAt || 0, item.retryAt);
          item.error = 'Profile TikTok chưa đăng nhập/phiên hết hạn — đã tắt tài khoản đích, comment chờ gán tài khoản khác';
          log(st, 'error', `Tắt tài khoản TikTok ${ackPage.name}: ${item.error}`);
          result = { ok: true, postponed: true, reassigned: true, error: item.error };
        } else {
          result = failItem(st, item, workerError);
          // Worker lỗi tới terminal thì nhả đích; còn retry thì giữ lease để
          // tài khoản tool kia không claim cùng username trong lúc job chờ lại.
          if (item.status === 'failed' && ackCtx && ackPage) releaseCoordinationLease(ackCtx, ackPage);
        }
      }
      pruneAll(s); await save(s);
      const freshAckCtx = coordinationContext(st, coordOpts(s, email));
      return send(200, { ok: true, ...result, status: item.status,
        coordination: freshAckCtx ? coordinationStatus(freshAckCtx) : null });
    }

    const sess = auth(req, s);
    if (!sess) return send(401, { error: 'Chưa đăng nhập' });
    const email = sess.email;
    const w = ws(s, email);
    const st = w[b.stream === 'tiktok' ? 'tiktok' : 'fb'];
    let extra = {};

    if (b.action === 'logout' || b.action === 'logoutAll') {
      s.revokedSessions[sess.jti] = sess.exp; // revoke thật phía server
      if (b.action === 'logoutAll') { s.users[email] ||= {}; s.users[email].sessionsRevokedBefore = now(); }
      await save(s);
      return send(200, { ok: true }, { 'Set-Cookie': 'session=; Path=/; HttpOnly; Secure; Max-Age=0' });
    }

    if (b.action === 'changePassword') {
      if (accountRole(s, email) === 'admin' && sess.authLevel !== 'otp')
        return send(403, { error: 'Tài khoản quản trị cần xác thực OTP email trước khi đổi mật khẩu' });
      const ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || 'unknown';
      const key = `change-password|${email}|${ip}`;
      const locked = passwordAttemptState(s, key);
      if (locked) return send(429, { error: 'Thử đổi mật khẩu sai quá nhiều lần, thử lại sau ít phút', retryAfterSec: Math.ceil((locked.lockedUntil - now()) / 1000) });
      const currentPassword = String(b.currentPassword || '');
      const newPassword = String(b.newPassword || '');
      const confirmPassword = String(b.confirmPassword || '');
      if (newPassword.length < 8) return send(400, { error: 'Mật khẩu mới cần từ 8 ký tự' });
      if (newPassword !== confirmPassword) return send(400, { error: 'Mật khẩu mới nhập lại chưa khớp' });
      if (newPassword === currentPassword) return send(400, { error: 'Mật khẩu mới phải khác mật khẩu hiện tại' });
      const v = verifyPassword(currentPassword, s.users[email]?.hash);
      if (!v.ok) {
        const a = recordPasswordFailure(s, key); await save(s);
        return send(a.lockedUntil > now() ? 429 : 403, { error: 'Mật khẩu hiện tại chưa đúng' });
      }
      const changedAt = now();
      s.users[email] = { ...(s.users[email] || {}), hash: hashPassword(newPassword), passwordChangedAt: changedAt, sessionsRevokedBefore: changedAt + 1 };
      s.revokedSessions[sess.jti] = sess.exp;
      delete s.loginAttempts[key];
      delete s.adminOtp[email];
      await save(s);
      return send(200, { ok: true, passwordChanged: true, passwordChangedAt: changedAt }, {
        'Set-Cookie': `session=${encodeURIComponent(makeSession(email, changedAt + 1, sess.authLevel))}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=43200`,
      });
    }
    if (b.action?.startsWith('admin')) {
      if (accountRole(s, email) !== 'admin') return send(403, { error: 'Chỉ tài khoản quản trị mới vào được khu vực này' });
      if (sess.authLevel !== 'otp') return send(403, { error: 'Tài khoản quản trị cần xác thực OTP email' });
      if (b.action === 'adminOverview') return send(200, { ok: true, admin: adminOverview(s) });
      if (b.action === 'adminVersionDetail') {
        const version = (s.adminVersions || []).find(v => v.id === b.id);
        if (!version) return send(404, { error: 'Không thấy phiên bản' });
        return send(200, { ok: true, version: { id: version.id, at: version.at, actor: version.actor, action: version.action, target: version.target, summary: version.summary, snapshot: version.snapshot }, compare: snapshotSummary(version.snapshot, sanitizedSnapshot(s)) });
      }
      if (b.action === 'adminRestoreVersion') {
        const version = (s.adminVersions || []).find(v => v.id === b.id);
        if (!version) return send(404, { error: 'Không thấy phiên bản' });
        saveAdminVersion(s, email, 'before_restore', version.id, `Bản trước khi khôi phục ${new Date(version.at).toISOString()}`);
        restoreSnapshot(s, structuredClone(version.snapshot));
        auditAdmin(s, email, 'restore_version', version.id, version.action);
        pruneAll(s); await save(s);
        return send(200, { ok: true, restoredVersionId: version.id, admin: adminOverview(s) });
      }
      saveAdminVersion(s, email, b.action, String(b.targetEmail || b.target || 'all'), 'Bản trước khi chỉnh sửa');
      if (b.action === 'adminEmergencyStop') {
        let cancelled = 0, streams = 0;
        for (const accountEmail of Object.keys(effectiveAccounts(s))) {
          const account = ws(s, accountEmail);
          for (const st of [account.fb, account.tiktok]) {
            streams++; stopTool(st);
            releaseCoordinationForAccount(s, accountEmail, streamCoordinationKey(st), st.platform);
            for (const q of st.queue) if (q.status === 'pending') {
              cancelPendingComment(st, q, now(), 'Tắt tool từ quản trị — hủy comment, không mất lượt Page'); cancelled++;
            }
            log(st, 'warn', `TẮT TOOL TỪ QUẢN TRỊ: đã huỷ comment chờ gửi, worker tắt theo tool`);
          }
        }
        auditAdmin(s, email, 'emergency_stop', 'all', `cancelled=${cancelled}`); pruneAll(s); await save(s);
        return send(200, { ok: true, cancelled, streams, admin: adminOverview(s) });
      }

      if (b.action === 'adminCreateAccount') {
        const targetEmail = String(b.targetEmail || '').toLowerCase().trim();
        const role = b.role === 'admin' ? 'admin' : 'user';
        const password = String(b.password || '');
        if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(targetEmail)) return send(400, { error: 'Email tài khoản chưa hợp lệ' });
        if (accountRole(s, targetEmail)) return send(409, { error: 'Tài khoản đã tồn tại' });
        if (password.length < 8) return send(400, { error: 'Mật khẩu tạm cần từ 8 ký tự' });
        const createdAt = now(); s.users[targetEmail] = { hash: hashPassword(password), role, disabled: false, createdAt, updatedAt: createdAt, passwordChangedAt: createdAt, createdBy: maskEmail(email) };
        ws(s, targetEmail);
        auditAdmin(s, email, 'create_account', maskEmail(targetEmail), `role=${role}`);
        await save(s);
        return send(200, { ok: true, admin: adminOverview(s) });
      }
      if (b.action === 'adminUpdateAccount') {
        const targetEmail = String(b.targetEmail || '').toLowerCase().trim();
        if (!accountRole(s, targetEmail)) return send(404, { error: 'Tài khoản đích không tồn tại' });
        const role = b.role === 'admin' ? 'admin' : 'user';
        const disabled = !!b.disabled;
        const admins = Object.keys(effectiveAccounts(s)).filter(x => accountRole(s, x) === 'admin' && !s.users[x]?.disabled);
        if (targetEmail === email && (role !== 'admin' || disabled)) return send(400, { error: 'Không thể tự hạ quyền hoặc khóa tài khoản quản trị đang dùng' });
        if (accountRole(s, targetEmail) === 'admin' && (role !== 'admin' || disabled) && admins.length <= 1)
          return send(400, { error: 'Không thể hạ quyền/khóa quản trị viên cuối cùng' });
        const updatedAt = now(); s.users[targetEmail] = { ...(s.users[targetEmail] || {}), role, disabled, updatedAt, sessionsRevokedBefore: updatedAt + 1 };
        delete s.adminOtp[targetEmail];
        auditAdmin(s, email, 'update_account', maskEmail(targetEmail), `role=${role};disabled=${disabled}`);
        await save(s);
        return send(200, { ok: true, admin: adminOverview(s) });
      }
      if (b.action === 'adminDeleteAccount') {
        const targetEmail = String(b.targetEmail || '').toLowerCase().trim();
        if (!accountRole(s, targetEmail)) return send(404, { error: 'Tài khoản đích không tồn tại' });
        if (targetEmail === email) return send(400, { error: 'Không thể xóa tài khoản quản trị đang dùng' });
        if (ACCOUNTS[targetEmail]) return send(400, { error: 'Tài khoản cấu hình hệ thống chỉ có thể khóa, không xóa' });
        delete s.users[targetEmail]; delete s.data[targetEmail]; delete s.adminOtp[targetEmail];
        auditAdmin(s, email, 'delete_account', maskEmail(targetEmail));
        await save(s);
        return send(200, { ok: true, admin: adminOverview(s) });
      }
      if (['adminSaveStream','adminBankAction','adminPageAction','adminQueueAction','adminClearLogs'].includes(b.action)) {
        const targetEmail = String(b.targetEmail || '').toLowerCase().trim();
        if (!accountRole(s, targetEmail)) return send(404, { error: 'Tài khoản đích không tồn tại' });
        const streamKey = b.stream === 'tiktok' ? 'tiktok' : 'fb';
        const targetStream = ws(s, targetEmail)[streamKey];
        if (b.action === 'adminSaveStream') {
          const x = b.settings || {};
          if (x.bankRatio !== undefined) targetStream.bankRatio = Math.max(0, Math.min(100, +x.bankRatio || 0));
          if (x.spacingMin !== undefined) targetStream.spacingMin = Math.max(5, Math.min(3600, +x.spacingMin || targetStream.spacingMin));
          if (x.spacingMax !== undefined) targetStream.spacingMax = Math.max(targetStream.spacingMin, Math.min(3600, +x.spacingMax || targetStream.spacingMax));
          if (x.hourlyLimit !== undefined) targetStream.hourlyLimit = Math.max(1, Math.min(1000, +x.hourlyLimit || targetStream.hourlyLimit));
          if (x.pendingCancelAfterSec !== undefined) targetStream.pendingCancelAfterSec = normalizePendingCancelAfterSec(x.pendingCancelAfterSec);
          if (x.mode) targetStream.mode = x.mode === 'eaa_live' ? 'eaa_live' : 'dry_run';
          if (x.liveUrl !== undefined) targetStream.liveUrl = String(x.liveUrl || '').slice(0, 1000);
          if (x.liveTitle !== undefined) targetStream.liveTitle = String(x.liveTitle || '').slice(0, 300);
          if (x.serviceFocus !== undefined) targetStream.serviceFocus = normalizeServiceFocus(x.serviceFocus);
          if (x.serviceFocusList !== undefined) targetStream.serviceFocusList = normalizeServiceFocusList(x.serviceFocusList, targetStream.serviceFocus);
          syncServiceFocus(targetStream);
          if (x.geminiPrompt !== undefined) targetStream.geminiPrompt = normalizeGeminiPrompt(x.geminiPrompt);
          if (x.geminiModel !== undefined) targetStream.geminiModel = validGeminiModel(x.geminiModel);
          if (x.geminiApiKey) {
            targetStream.geminiApiKey = encryptToken(String(x.geminiApiKey));
            targetStream.geminiKeyLast4 = String(x.geminiApiKey).slice(-4);
          }
          if (x.clearGeminiKey) { targetStream.geminiApiKey = ''; targetStream.geminiKeyLast4 = ''; }
          if (Array.isArray(x.rules)) targetStream.rules = x.rules.slice(0, 200).map((r, i) => ({
            id: String(r.id || ('r' + i)), fromText: String(r.fromText || '').slice(0, 100),
            toVariants: parseVariants(r.toVariants?.length ? r.toVariants : r.toText),
            toText: parseVariants(r.toVariants?.length ? r.toVariants : r.toText)[0] || '',
            enabled: r.enabled !== false,
          })).filter(r => r.fromText && r.toVariants.length);
          targetStream.liveCoordKey = streamCoordinationKey(targetStream);
          markSaved(targetStream, 'settings', 'live', 'ai', 'rules');
        } else if (b.action === 'adminBankAction') {
          if (b.op === 'add') addBankLines(targetStream, b.text);
          else if (b.op === 'resetUsed') targetStream.bank.forEach(x => { x.used = false; x.usedAt = 0; x.updatedAt = now(); });
          else {
            const item = targetStream.bank.find(x => x.id === b.id);
            if (!item && b.op !== 'delete') return send(404, { error: 'Không thấy câu kho' });
            if (b.op === 'delete') targetStream.bank = targetStream.bank.filter(x => x.id !== b.id);
            else if (b.op === 'update') {
              if (b.text !== undefined) item.text = String(b.text).slice(0, 500);
              if (b.enabled !== undefined) item.enabled = !!b.enabled;
              if (b.used !== undefined) { item.used = !!b.used; item.usedAt = item.used ? now() : 0; }
              item.updatedAt = now();
            }
          }
          markSaved(targetStream, 'bank');
        } else if (b.action === 'adminPageAction') {
          const page = targetStream.pages.find(x => x.id === b.id);
          if (!page) return send(404, { error: 'Không thấy Page/tài khoản' });
          if (b.op === 'delete') targetStream.pages = targetStream.pages.filter(x => x.id !== b.id);
          else {
            for (const field of ['name','url','graphId','username','personaKnowledge','personaSpelling','personaProfile','personaNotes','personaVoice','personaTypingStyle','note'])
              if (b[field] !== undefined) page[field] = String(b[field] || '').slice(0, 1000);
            if (b.enabled !== undefined) page.enabled = !!b.enabled;
            if (b.token) {
              let plainToken = String(b.token);
              if (targetStream.platform === 'facebook') {
                const v = await verifyFbToken(plainToken, { graphId: page.graphId, url: page.url, name: page.name });
                if (v.error) return send(400, { error: v.error });
                page.graphId = v.id; page.name = v.name; plainToken = v.token;
                page.verificationStatus = 'verified'; page.verifiedAt = now(); page.tokenError = '';
              } else page.verificationStatus = 'awaiting_token';
              page.token = encryptToken(plainToken); page.tokenLast4 = plainToken.slice(-4);
            }
            if (b.clearToken) { page.token = ''; page.tokenLast4 = ''; page.verificationStatus = 'awaiting_token'; }
            page.updatedAt = now();
          }
        } else if (b.action === 'adminQueueAction') {
          if (b.op === 'clearDone') targetStream.queue = targetStream.queue.filter(q => ['pending','dispatching'].includes(q.status));
          else {
            const item = targetStream.queue.find(x => x.id === b.id);
            if (!item) return send(404, { error: 'Không thấy comment hàng chờ' });
            if (b.op === 'delete') targetStream.queue = targetStream.queue.filter(x => x.id !== b.id);
            else if (b.op === 'cancel' && item.status === 'pending') cancelPendingComment(targetStream, item, now(), 'Hủy comment từ quản trị — không mất lượt Page');
            else if (b.op === 'update' && item.status === 'pending') item.text = String(b.text || item.text).slice(0, 500);
          }
        } else if (b.action === 'adminClearLogs') targetStream.logs = [];
        if (b.action === 'adminPageAction') markSaved(targetStream, 'pages');
        auditAdmin(s, email, b.action, `${maskEmail(targetEmail)}/${streamKey}`, String(b.op || ''));
        pruneAll(s); await save(s);
        return send(200, { ok: true, admin: adminOverview(s) });
      }
      if (b.action !== 'adminResetPassword') return send(400, { error: 'action quản trị không hợp lệ' });
      const targetEmail = String(b.targetEmail || '').toLowerCase().trim();
      const newPassword = String(b.newPassword || '');
      const confirmPassword = String(b.confirmPassword || '');
      if (!accountRole(s, targetEmail)) return send(404, { error: 'Tài khoản đích không tồn tại' });
      if (newPassword.length < 8) return send(400, { error: 'Mật khẩu mới cần từ 8 ký tự' });
      if (newPassword !== confirmPassword) return send(400, { error: 'Mật khẩu mới nhập lại chưa khớp' });
      const ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || 'unknown';
      const key = `admin-reset-password|${email}|${ip}`;
      const locked = passwordAttemptState(s, key);
      if (locked) return send(429, { error: 'Thử lại sau ít phút', retryAfterSec: Math.ceil((locked.lockedUntil - now()) / 1000) });
      const v = verifyPassword(String(b.currentPassword || ''), s.users[email]?.hash);
      if (!v.ok) {
        const a = recordPasswordFailure(s, key); await save(s);
        return send(a.lockedUntil > now() ? 429 : 403, { error: 'Mật khẩu quản trị hiện tại chưa đúng' });
      }
      const changedAt = now();
      s.users[targetEmail] = { ...(s.users[targetEmail] || {}), hash: hashPassword(newPassword), passwordChangedAt: changedAt, updatedAt: changedAt, sessionsRevokedBefore: changedAt + 1 };
      delete s.adminOtp[targetEmail];
      delete s.loginAttempts[key]; auditAdmin(s, email, 'reset_password', maskEmail(targetEmail));
      await save(s);
      return send(200, { ok: true, passwordReset: true, targetEmail: maskEmail(targetEmail), admin: adminOverview(s) });
    }
    if (b.action === 'saveServiceFocus') {
      if (b.serviceFocusList !== undefined) st.serviceFocusList = normalizeServiceFocusList(b.serviceFocusList, b.serviceFocus);
      else if (b.serviceFocus !== undefined) { st.serviceFocus = normalizeServiceFocus(b.serviceFocus); st.serviceFocusList = normalizeServiceFocusList(null, st.serviceFocus); }
      else { st.serviceFocus = normalizeServiceFocus(b); st.serviceFocusList = normalizeServiceFocusList(null, st.serviceFocus); }
      syncServiceFocus(st);
      markSaved(st, 'service', 'settings');
      const names = activeServiceFocusList(st).map(f => f.name);
      log(st, 'ok', names.length
        ? `Lưu ${names.length} dịch vụ ghim phiên live: ${names.join(', ')} (xoay vòng theo tỉ lệ, hỏi giá tối đa 1/5)`
        : 'Đã xóa dịch vụ ghim phiên live');
      extra = { serviceFocus: st.serviceFocus, serviceFocusList: st.serviceFocusList };
    } else if (b.action === 'saveGeminiPrompt') {
      st.geminiPrompt = normalizeGeminiPrompt(b.geminiPrompt);
      markSaved(st, 'ai', 'settings');
      log(st, 'ok', 'Đã lưu Prompt Gemini tùy chỉnh');
      extra = { geminiPrompt: st.geminiPrompt, geminiPromptDefault: DEFAULT_GEMINI_PROMPT };
    } else if (b.action === 'saveSession') {
      if (b.serviceFocusList !== undefined) st.serviceFocusList = normalizeServiceFocusList(b.serviceFocusList, b.serviceFocus);
      if (b.serviceFocus !== undefined && b.serviceFocusList === undefined) { st.serviceFocus = normalizeServiceFocus(b.serviceFocus); st.serviceFocusList = normalizeServiceFocusList(null, st.serviceFocus); }
      if (b.serviceFocus !== undefined || b.serviceFocusList !== undefined) { syncServiceFocus(st); markSaved(st, 'service'); }
      const oldLiveKey = streamCoordinationKey(st);
      const oldLiveUrl = st.liveUrl || '';
      st.liveUrl = String(b.liveUrl || '').trim();
      // Link mới thay phiên cũ: tên/mã cũ trong ô không được giữ lại gây hiểu nhầm
      st.liveTitle = st.liveUrl !== oldLiveUrl ? '' : (b.liveTitle || st.liveTitle || '');
      let manual = String(b.liveObjectId || '').trim();
      if (st.platform === 'facebook' && st.liveUrl) {
        const fromUrl = parseFbId(st.liveUrl);
        if (fromUrl.id) manual = ''; // mã tách từ link mới thắng mã cũ còn trong ô
      }
      markSaved(st, 'live');
      if (st.platform === 'tiktok') {
        if (manual && !/^\d{5,}$/.test(manual))
          return send(400, { error: 'Room ID TikTok phải là dãy số (từ 5 chữ số), hoặc để trống để tách từ link live' });
        st.liveObjectId = manual;
        st.liveCoordKey = parseTikTokLiveKey(st.liveUrl, manual);
        st.liveSlug = st.liveCoordKey;
        st.liveNeedsResolve = !!st.liveUrl && !st.liveCoordKey;
      } else if (manual) {
        if (!/^\d{5,}$/.test(manual)) return send(400, { error: 'Graph object ID phải là dãy số (từ 5 chữ số)' });
        st.liveObjectId = manual; st.liveSlug = ''; st.liveNeedsResolve = false;
        st.liveObjectVerifyStatus = 'unverified'; st.liveObjectVerifyError = ''; st.liveObjectVerifyReason = ''; st.liveObjectVerifyTrace = []; st.liveObjectVerifyAt = 0;
        if (process.env.FB_RESOLVE !== '0' || fetchOverride) {
          const v = await verifyFbLiveObject(st, [{ id: manual, source: 'manual' }]);
          st.liveObjectVerifyStatus = v.status; st.liveObjectVerifyError = v.error; st.liveObjectVerifyReason = v.reason; st.liveObjectVerifyTrace = v.trace; st.liveObjectVerifyAt = now();
          if (v.verifiedId) st.liveObjectId = v.verifiedId;
        }
        st.liveCoordKey = streamCoordinationKey(st);
      } else {
        const parsed = parseFbId(st.liveUrl);
        st.liveObjectId = parsed.id || ''; st.liveSlug = parsed.slug || '';
        st.liveNeedsResolve = !!parsed.needsResolve;
        st.liveObjectVerifyStatus = 'unverified'; st.liveObjectVerifyError = ''; st.liveObjectVerifyReason = ''; st.liveObjectVerifyTrace = []; st.liveObjectVerifyAt = 0;
        let candidates = extractFbCandidatesFromUrl(st.liveUrl, 'url');
        let resolvedFinalUrl = '';
        if (parsed.needsResolve && (process.env.FB_RESOLVE !== '0' || fetchOverride)) {
          try {
            const resolved = await resolveFbUrl(st.liveUrl);
            if (resolved?.finalUrl) resolvedFinalUrl = resolved.finalUrl;
            if (resolved?.candidates?.length) candidates = mergeFbCandidates(candidates, resolved.candidates);
            if (resolved?.id) { st.liveObjectId = resolved.id; st.liveNeedsResolve = false; }
          } catch { /* giữ slug + cờ needsResolve */ }
        }
        if ((candidates.length || resolvedFinalUrl || st.liveUrl) && (process.env.FB_RESOLVE !== '0' || fetchOverride)) {
          const v = await verifyFbLiveObject(st, candidates, { finalUrl: resolvedFinalUrl || st.liveUrl });
          st.liveObjectVerifyStatus = v.status; st.liveObjectVerifyError = v.error; st.liveObjectVerifyReason = v.reason; st.liveObjectVerifyTrace = v.trace; st.liveObjectVerifyAt = now();
          if (v.verifiedId) { st.liveObjectId = v.verifiedId; st.liveNeedsResolve = false; }
        }
        st.liveCoordKey = streamCoordinationKey(st);
      }
      const newLiveKey = streamCoordinationKey(st);
      let clearedFlow = null;
      if ((oldLiveKey && oldLiveKey !== newLiveKey) || (b.autoStart && st.liveUrl)) {
        clearedFlow = clearSessionFlow(s, email, st, { liveKeys: [oldLiveKey, newLiveKey] });
      }
      // Dán link là tự chạy: tự đặt tên phiên nếu trống, kiểm tra đủ điều kiện
      // rồi mới bật running; thiếu gì báo rõ, không chạy nửa vời.
      if (!st.liveTitle && st.liveUrl) {
        const seg = String(st.liveUrl).match(/facebook\.com\/([^/?#]+)/i)?.[1];
        st.liveTitle = (seg && !/^(share|watch|videos?|reels?|live)$/i.test(seg))
          ? decodeURIComponent(seg).replace(/[._-]+/g, ' ')
          : (st.liveObjectId ? 'Phiên live ' + st.liveObjectId : 'Phiên live');
      }
      let autoStarted = false; const missing = [];
      if (b.autoStart && st.liveUrl) {
        if (st.platform === 'facebook' && !st.liveObjectId)
          missing.push('chưa tách được mã live từ link (dán link live đầy đủ hoặc Graph object ID)');
        if (st.platform === 'facebook' && st.liveObjectVerifyStatus === 'failed')
          missing.push(`mã live không load/comment được qua Graph (${st.liveObjectVerifyError || 'lỗi object'}) — dán link live đầy đủ hoặc Graph object ID đúng`);
        const readyPages = st.pages.filter(p => p.enabled && p.token && p.verificationStatus === 'verified');
        if (!readyPages.length)
          missing.push(st.platform === 'facebook'
            ? 'chưa có Page đang Mở với token verified (thêm/kiểm tra token ở mục 1.2)'
            : 'chưa có tài khoản đang Mở');
        if ((st.bankRatio || 0) > 0 && !st.bank.some(x => x.enabled !== false))
          missing.push(`kho comment đang trống nhưng tỉ lệ kho là ${st.bankRatio}% (nạp kho ở Bước 1 hoặc kéo tỉ lệ kho về 0% để chạy theo host)`);
        if (!missing.length) {
          startTool(st); st.sessionStartedAt = now(); autoStarted = true;
          log(st, 'ok', 'Dán link live → tự chạy toàn bộ workflow: ' + (st.liveTitle || st.liveUrl));
        } else {
          stopTool(st);
          log(st, 'warn', 'Đã lưu phiên live nhưng chưa tự chạy, còn thiếu: ' + missing.join('; '));
        }
      }
      if (clearedFlow) log(st, 'ok', `Phiên live mới: đã xóa luồng cũ (${clearedFlow.transcripts} transcript, ${clearedFlow.queue} comment/hàng đợi, ${clearedFlow.logs} log, bộ đếm đã gửi/QC/Page đang giữ về 0). Giữ Page/token/kho/cấu hình/tỉ lệ ${st.bankRatio}% kho.`);
      extra = { liveObjectId: st.liveObjectId, liveCoordKey: newLiveKey,
        liveNeedsResolve: st.liveNeedsResolve, liveSlug: st.liveSlug,
        liveTitle: st.liveTitle, liveSavedAt: st.liveSavedAt, runState: st.runState, autoStarted, missing, clearedFlow,
        dispatched: autoStarted ? ((await dispatchDue(st, { save: saveState, ...coordOpts(s, email) })).results || []) : [] };
      log(st, st.liveNeedsResolve ? 'warn' : 'info',
        'Lưu phiên live ' + st.liveUrl + (st.liveNeedsResolve
          ? (st.platform === 'tiktok'
            ? ' — chưa tách được khóa live TikTok; dùng link /@host/live, link share vt/vm.tiktok.com hoặc nhập Room ID'
            : ` — link rút gọn (${st.liveSlug}) chưa resolve được, cần dán Graph object ID thật`)
          : newLiveKey ? ' · khóa điều phối ' + newLiveKey : ''));
    } else if (b.action === 'saveSettings' || b.action === 'saveBankSettings') {
      const added = b.action === 'saveBankSettings' ? addBankLines(st, b.text) : 0;
      if (b.bankRatio !== undefined) st.bankRatio = Math.max(0, Math.min(100, +b.bankRatio || 0));
      if (b.spacingMin !== undefined) st.spacingMin = Math.max(5, Math.min(3600, +b.spacingMin || st.spacingMin || 45));
      if (b.spacingMax !== undefined) st.spacingMax = Math.max(st.spacingMin, Math.min(3600, +b.spacingMax || st.spacingMax || 90));
      if (b.hourlyLimit !== undefined) st.hourlyLimit = Math.max(1, Math.min(1000, +b.hourlyLimit || st.hourlyLimit || 30));
      if (b.pendingCancelAfterSec !== undefined) st.pendingCancelAfterSec = normalizePendingCancelAfterSec(b.pendingCancelAfterSec);
      if (b.mode) st.mode = b.mode === 'eaa_live' ? 'eaa_live' : 'dry_run';
      markSaved(st, 'bank', 'settings');
      log(st, 'ok', `Lưu kho cố định: +${added} câu mới, tổng ${st.bank.length} câu, tỉ lệ kho ${st.bankRatio}%`);
    } else if (b.action === 'addPages') {
      // Nạp hàng loạt (quy mô ~80 Page): 1 request, lỗi từng Page không hỏng cả lô,
      // trùng Graph ID (trong lô hoặc đã có) tự bỏ qua thay vì nhân đôi vòng luân phiên.
      const list = Array.isArray(b.pages) ? b.pages.slice(0, 100) : [];
      const results = [];
      for (const entry of list) {
        if (st.pages.length >= MAX_PAGES) { results.push({ name: entry?.name || '', ok: false, error: 'Đã đạt trần ' + MAX_PAGES + ' Page' }); continue; }
        const plainToken = String(entry?.token || '');
        const page = {
          id: id(), name: String(entry?.name || '').slice(0, 200), url: entry?.url || '', graphId: entry?.graphId || '',
          token: plainToken ? encryptToken(plainToken) : '', tokenLast4: plainToken.slice(-4), enabled: true,
          personaKnowledge: entry?.personaKnowledge || 'low', personaSpelling: entry?.personaSpelling || 'natural',
          personaProfile: entry?.personaProfile || '', personaNotes: entry?.personaNotes || '', note: entry?.note || '',
          personaVoice: entry?.personaVoice || '', personaTypingStyle: entry?.personaTypingStyle || '',
          sentCount: 0, verificationStatus: plainToken ? 'verified' : 'awaiting_token', tokenError: '', updatedAt: now(),
          username: st.platform === 'tiktok' ? tiktokUsername(entry) : '',
        };
        try {
          if (st.platform === 'facebook' && plainToken) {
            const v = await verifyFbToken(plainToken, { graphId: entry?.graphId, url: entry?.url, name: entry?.name });
            if (v.error) { results.push({ name: page.name, ok: false, error: v.error }); continue; }
            page.graphId = v.id; page.name = v.name; page.verifiedAt = now();
            page.token = encryptToken(v.token); page.tokenLast4 = v.token.slice(-4);
          }
          const dup = st.platform === 'tiktok'
            ? st.pages.find(x => pageCoordKey(x, 'tiktok') && pageCoordKey(x, 'tiktok') === pageCoordKey(page, 'tiktok'))
            : dupGraphId(st, page.graphId);
          if (dup) { results.push({ name: page.name, ok: false, error: (st.platform === 'tiktok' ? 'Tài khoản TikTok' : 'Page') + ' đã có trong tool: ' + dup.name }); continue; }
          st.pages.push(page);
          results.push({ name: page.name, graphId: page.graphId, username: page.username || '', ok: true });
        } catch (e) { results.push({ name: page.name, ok: false, error: String(e.message || e) }); }
      }
      if (results.some(r => r.ok)) markSaved(st, 'pages');
      extra = { bulkResults: results, addedPages: results.filter(r => r.ok).length };
      log(st, 'ok', `Nạp hàng loạt: +${extra.addedPages}/${list.length} Page (tổng ${st.pages.length})`);
    } else if (b.action === 'bulkPages') {
      const ids = new Set(Array.isArray(b.ids) ? b.ids : []);
      let changed = 0;
      const bulkCtx = coordinationContext(st, coordOpts(s, email));
      if (b.op === 'delete') {
        if (bulkCtx) for (const pg of st.pages.filter(x => ids.has(x.id))) releaseCoordinationLease(bulkCtx, pg);
        const before = st.pages.length;
        st.pages = st.pages.filter(x => !ids.has(x.id)); changed = before - st.pages.length;
        for (const q of st.queue) if (q.status === 'pending' && (ids.has(q.pageId) || ids.has(q.suggestedPageId))) {
          q.pageId = null; q.pageName = ''; q.suggestedPageId = null; q.suggestedPageName = '';
          q.error = 'Page gợi ý đã bị xoá — comment chờ gán Page khác lúc gửi';
        }
      } else {
        for (const p of st.pages) if (ids.has(p.id)) {
          p.enabled = !!b.enabled; changed++;
          if (!p.enabled && bulkCtx) releaseCoordinationLease(bulkCtx, p);
        }
      }
      if (changed) { for (const p of st.pages) if (ids.has(p.id)) p.updatedAt = now(); markSaved(st, 'pages'); }
      extra = { changed };
    } else if (b.action === 'bulkBank') {
      const ids = new Set(Array.isArray(b.ids) ? b.ids : []);
      let changed = 0;
      if (b.op === 'delete') {
        const before = st.bank.length;
        st.bank = st.bank.filter(x => !ids.has(x.id)); changed = before - st.bank.length;
      } else {
        for (const x of st.bank) if (ids.has(x.id)) { x.enabled = !!b.enabled; x.updatedAt = now(); changed++; }
      }
      markSaved(st, 'bank'); extra = { changed };
    } else if (b.action === 'addPage') {
      if (st.pages.length >= MAX_PAGES) return send(400, { error: 'Đã đạt trần ' + MAX_PAGES + ' Page' });
      const plainToken = String(b.token || '').trim();
      const page = {
        id: id(), name: String(b.name || '').trim(), url: String(b.url || '').trim(),
        graphId: fbGraphIdFrom(b.graphId) || fbGraphIdFrom(b.url),
        token: plainToken ? encryptToken(plainToken) : '', enabled: true, persona: b.persona || '',
        personaKnowledge: b.personaKnowledge || 'low', personaSpelling: b.personaSpelling || 'natural',
        personaProfile: b.personaProfile || '', personaNotes: b.personaNotes || '', note: b.note || '',
        personaVoice: b.personaVoice || '', personaTypingStyle: b.personaTypingStyle || '',
        sentCount: 0, verificationStatus: plainToken ? 'verified' : 'awaiting_token', tokenError: '', tokenLast4: plainToken.slice(-4), updatedAt: now(),
        username: st.platform === 'tiktok' ? tiktokUsername(b) : '',
      };
      if (st.platform === 'facebook' && plainToken) {
        const v = await verifyFbToken(plainToken, { graphId: b.graphId, url: b.url, name: b.name });
        if (v.error) return send(400, { error: v.error });
        page.graphId = v.id; page.name = v.name; page.verifiedAt = now();
        page.token = encryptToken(v.token); page.tokenLast4 = v.token.slice(-4); page.verificationStatus = 'verified';
      }
      const dupPage = st.platform === 'tiktok'
        ? st.pages.find(x => pageCoordKey(x, 'tiktok') && pageCoordKey(x, 'tiktok') === pageCoordKey(page, 'tiktok'))
        : dupGraphId(st, page.graphId);
      if (dupPage) return send(400, { error: (st.platform === 'tiktok' ? 'Tài khoản TikTok' : 'Page') + ' đã có trong tool: ' + dupPage.name + ' — không thêm trùng' });
      st.pages.push(page); markSaved(st, 'pages');
      log(st, 'ok', 'Thêm ' + (st.platform === 'facebook' ? 'Page ' : 'tài khoản ') + page.name);
    } else if (b.action === 'togglePage') {
      const p = st.pages.find(x => x.id === b.id);
      if (p) { p.enabled = !p.enabled; p.updatedAt = now(); markSaved(st, 'pages'); if (!p.enabled) { const c = coordinationContext(st, coordOpts(s, email)); if (c) releaseCoordinationLease(c, p); } }
    } else if (b.action === 'deletePage') {
      const deleting = st.pages.find(x => x.id === b.id);
      if (deleting) { const c = coordinationContext(st, coordOpts(s, email)); if (c) releaseCoordinationLease(c, deleting); }
      st.pages = st.pages.filter(x => x.id !== b.id); markSaved(st, 'pages');
      for (const q of st.queue) if (q.status === 'pending' && (q.pageId === b.id || q.suggestedPageId === b.id)) {
        q.pageId = null; q.pageName = ''; q.suggestedPageId = null; q.suggestedPageName = ''; q.error = 'Page gợi ý đã bị xoá — comment chờ gán Page khác lúc gửi';
      }
    } else if (b.action === 'saveBank') {
      const added = addBankLines(st, b.text);
      markSaved(st, 'bank');
      log(st, 'ok', `Lưu kho cố định: +${added} câu mới, tổng ${st.bank.length} câu`);
    } else if (b.action === 'resetBank') {
      st.bank.forEach(x => { x.used = false; x.usedAt = 0; x.updatedAt = now(); });
      markSaved(st, 'bank'); log(st, 'info', 'Reset trạng thái đã dùng của kho cố định');
    } else if (b.action === 'addTranscript') {
      if (isSkippableTranscript(b.text)) { extra = { skipped: true, dispatched: [] }; pruneAll(s); await save(s); return send(200, { ok: true, ...extra, fb: pubStream(w.fb, coordOpts(s, email)), tiktok: pubStream(w.tiktok, coordOpts(s, email)) }); }
      const recentTranscripts = st.transcripts.slice(0, 4).map(t => t.text);
      st.transcripts.unshift({ id: id(), text: String(b.text || '').slice(0, 2000), at: now(), source: 'paste' });
      await genQueue(st, b.text, 'paste', { count: clampCommentLimit(st.commentsPerTranscript), recentTranscripts, ...coordOpts(s, email) });
      const due = await dispatchDue(st, { save: saveState, ...coordOpts(s, email) });
      extra = { dispatched: due.results || [] };
    } else if (b.action === 'setRun') {
      if (!['running', 'paused', 'stopped'].includes(b.state)) return send(400, { error: 'state chạy không hợp lệ' });
      if (b.state === 'running' && st.platform === 'facebook' && st.mode === 'eaa_live' && (!st.liveObjectId || st.liveObjectVerifyStatus === 'failed')) {
        stopTool(st);
        return send(400, { error: st.liveObjectVerifyError
          ? `Mã live không comment được (${st.liveObjectVerifyError}). Dán link live đầy đủ hoặc Graph object ID đúng ở Bước 1.1.`
          : 'Chưa có Graph object ID hợp lệ của live — dán link live đầy đủ ở Bước 1.1.' });
      }
      const wasRunning = st.runState === 'running'; const wasPaused = st.runState === 'paused';
      if (b.state === 'running') startTool(st); else if (b.state === 'paused') pauseTool(st); else stopTool(st);
      if (b.state !== 'running') releaseCoordinationForAccount(s, email, streamCoordinationKey(st), st.platform);
      let clearedFlow = null;
      if (b.state === 'running' && !wasRunning) {
        // Khởi động/chạy lại phiên mặc định xóa toàn bộ luồng cũ, giữ cấu hình.
        clearedFlow = clearSessionFlow(s, email, st);
        log(st, 'ok', `Khởi động phiên: đã xóa luồng cũ (${clearedFlow.transcripts} transcript, ${clearedFlow.queue} comment/hàng đợi, ${clearedFlow.logs} log, bộ đếm đã gửi/QC/Page đang giữ về 0), lấy CC đoạn live mới nhất.`);
      }
      log(st, 'warn', 'Trạng thái chạy: ' + b.state);
      const due = await dispatchDue(st, { save: saveState, ...coordOpts(s, email) });
      extra = { dispatched: due.results || [], clearedFlow };
    } else if (b.action === 'resetSession') {
      // Đặt lại tiến trình: xóa toàn bộ luồng cũ gồm comment đã gửi trong tool,
      // transcript/log/QC/bộ đếm/Page đang giữ; giữ Page/token/kho/cấu hình/phiên live.
      // Comment đã đăng công khai trên Facebook không bị xóa.
      if (!st.liveUrl) return send(400, { error: 'Chưa set phiên live — dán link livestream ở Bước 1.1 trước khi Đặt lại' });
      if (st.platform === 'facebook' && st.mode === 'eaa_live' && (!st.liveObjectId || st.liveObjectVerifyStatus === 'failed')) {
        stopTool(st);
        return send(400, { error: st.liveObjectVerifyError
          ? `Mã live không comment được (${st.liveObjectVerifyError}). Dán link live đầy đủ hoặc Graph object ID đúng ở Bước 1.1.`
          : 'Chưa có Graph object ID hợp lệ của live — dán link live đầy đủ ở Bước 1.1.' });
      }
      const clearedFlow = clearSessionFlow(s, email, st);
      startTool(st);
      log(st, 'ok', `Đã đặt lại lúc ${new Date(st.resetAt).toLocaleString('vi-VN')}: xóa ${clearedFlow.queue} comment/hàng đợi, ${clearedFlow.transcripts} transcript, ${clearedFlow.logs} log cũ, bộ đếm đã gửi/QC/Page đang giữ về 0. Giữ Page/token/kho/cấu hình/phiên live; comment đã đăng công khai không bị xóa. Đang chạy lại CC từ đoạn live mới nhất.`);
      extra = { resetAt: st.resetAt, clearedPending: clearedFlow.pending,
        clearedQueue: clearedFlow.queue, clearedSent: clearedFlow.sent,
        clearedTranscripts: clearedFlow.transcripts, clearedLogs: clearedFlow.logs, clearedFlow };
    } else if (b.action === 'dispatchDue') {
      // Nút bấm tay trên UI: gửi các comment tới giờ kể cả khi chưa bấm Chạy (giữ hành vi cũ)
      const due = await dispatchDue(st, { save: saveState, force: true, manual: true, ...coordOpts(s, email) });
      extra = { dispatched: due.results || [] };
    } else if (b.action === 'dispatchOne') {
      const it = st.queue.find(q => q.id === b.id);
      if (it) { it.approved = true; extra = { dispatched: [{ id: it.id, ...(await dispatch(st, it, { save: saveState, force: true, manual: true, ...coordOpts(s, email) })) }] }; }
    } else if (b.action === 'approveQueue') {
      const it = st.queue.find(q => q.id === b.id); if (it) it.approved = true;
      const due = await dispatchDue(st, { save: saveState, ...coordOpts(s, email) });
      extra = { dispatched: due.results || [] };
    } else if (b.action === 'deleteQueue') {
      st.queue = st.queue.filter(q => q.id !== b.id || q.status === 'dispatching');
    } else if (b.action === 'clearDone') {
      st.queue = st.queue.filter(q => q.status === 'pending' || q.status === 'dispatching');
    } else if (b.action === 'updatePage') {
      const p = st.pages.find(x => x.id === b.id);
      if (p) {
        const oldTargetKey = pageCoordKey(p, st.platform);
        const nextIdentity = { ...p, name: b.name ?? p.name, url: b.url ?? p.url,
          username: b.username ?? p.username };
        const nextTargetKey = pageCoordKey(nextIdentity, st.platform);
        if (st.platform === 'tiktok' && nextTargetKey
            && st.pages.some(x => x.id !== p.id && pageCoordKey(x, 'tiktok') === nextTargetKey))
          return send(400, { error: 'Tài khoản TikTok đã có trong tool — không đổi trùng username/tên profile' });
        if (oldTargetKey !== nextTargetKey || b.enabled === false) {
          const c = coordinationContext(st, coordOpts(s, email));
          if (c) releaseCoordinationLease(c, oldTargetKey);
        }
        Object.assign(p, {
          name: b.name ?? p.name, url: b.url ?? p.url,
          graphId: st.platform === 'facebook' ? (fbGraphIdFrom(b.graphId) || fbGraphIdFrom(b.url) || p.graphId) : p.graphId,
          note: b.note ?? p.note,
          personaKnowledge: b.personaKnowledge ?? p.personaKnowledge,
          personaSpelling: b.personaSpelling ?? p.personaSpelling,
          personaProfile: b.personaProfile ?? p.personaProfile,
          personaNotes: b.personaNotes ?? p.personaNotes, enabled: b.enabled ?? p.enabled,
          personaVoice: b.personaVoice ?? p.personaVoice, personaTypingStyle: b.personaTypingStyle ?? p.personaTypingStyle,
          username: st.platform === 'tiktok' ? tiktokUsername(nextIdentity) : p.username,
        });
        if (b.token !== undefined && b.token) {
          if (st.platform === 'facebook') {
            const v = await verifyFbToken(b.token, { graphId: p.graphId, url: p.url, name: p.name });
            if (v.error) return send(400, { error: v.error });
            const dupU = dupGraphId(st, v.id, p.id);
            if (dupU) return send(400, { error: 'Token thuộc Page đã có trong tool: ' + dupU.name });
            p.token = encryptToken(v.token); p.tokenLast4 = v.token.slice(-4); p.graphId = v.id; p.name = v.name;
            p.verificationStatus = 'verified'; p.tokenError = ''; p.verifiedAt = now();
          } else { p.token = encryptToken(b.token); p.tokenLast4 = String(b.token).slice(-4); p.verificationStatus = 'verified'; }
        } else if (b.token !== undefined) {
          p.token = ''; p.tokenLast4 = ''; p.verificationStatus = 'awaiting_token'; p.tokenError = '';
        }
      }
      if (p) { p.updatedAt = now(); markSaved(st, 'pages'); }
    } else if (b.action === 'verifyPage') {
      const p = st.pages.find(x => x.id === b.id);
      const token = decryptToken(p?.token);
      if (!p || !token) return send(400, { error: 'Page chưa có token' });
      const r = await graphFetch('https://graph.facebook.com/v21.0/me?fields=id,name&access_token=' + encodeURIComponent(token));
      const j = await r.json();
      if (!r.ok || j.error) {
        p.verificationStatus = 'token_invalid'; p.tokenError = j.error?.message || 'Token lỗi';
        log(st, 'error', 'Token ' + p.name + ' lỗi: ' + p.tokenError);
      } else {
        const dupV = dupGraphId(st, j.id, p.id);
        if (dupV) { p.verificationStatus = 'token_invalid'; p.tokenError = 'Token trùng Page ' + dupV.name; }
        else { p.verificationStatus = 'verified'; p.tokenError = ''; p.graphId = j.id; p.verifiedAt = now(); }
        log(st, 'ok', 'Token ' + p.name + ' kiểm tra đạt (Graph ID ' + j.id + ')');
      }
      if (p) { p.updatedAt = now(); markSaved(st, 'pages'); }
    } else if (b.action === 'removeToken') {
      const p = st.pages.find(x => x.id === b.id);
      if (p) { p.token = ''; p.tokenLast4 = ''; p.verificationStatus = 'awaiting_token'; p.updatedAt = now(); markSaved(st, 'pages'); }
    } else if (b.action === 'saveAutoSettings') {
      st.autoChunkSec = Math.max(15, Math.min(30, +b.autoChunkSec || 20));
      st.autoSttEngine = b.autoSttEngine === 'phowhisper' ? 'phowhisper' : 'faster-whisper';
      st.autoCommentsPerChunk = clampCommentLimit(b.autoCommentsPerChunk);
      st.commentsPerTranscript = clampCommentLimit(b.commentsPerTranscript);
      st.lowercaseStart = !!b.lowercaseStart;
      st.speed = Math.max(0.25, Math.min(4, +b.speed || 1));
      st.autoApprove = b.autoApprove !== false;
      if (b.defaultPersonaKnowledge) st.defaultPersonaKnowledge = b.defaultPersonaKnowledge === 'medium' ? 'medium' : 'low';
      if (b.defaultPersonaSpelling) st.defaultPersonaSpelling = b.defaultPersonaSpelling === 'correct' ? 'correct' : 'natural';
      markSaved(st, 'worker');
      log(st, 'info', 'Lưu cấu hình tự động hoá worker');
    } else if (b.action === 'saveAiSettings') {
      st.geminiModel = validGeminiModel(b.geminiModel);
      if (b.geminiPrompt !== undefined) st.geminiPrompt = normalizeGeminiPrompt(b.geminiPrompt);
      if (b.clearGeminiKey) {
        st.geminiApiKey = ''; st.geminiKeyLast4 = '';
        log(st, 'warn', 'Đã xoá Gemini API key khỏi tool');
      } else if (typeof b.geminiApiKey === 'string' && b.geminiApiKey.trim()) {
        const key = b.geminiApiKey.trim();
        if (key.length < 20 || key.length > 300 || /\s/.test(key))
          return send(400, { error: 'Gemini API key không hợp lệ' });
        st.geminiApiKey = encryptToken(key);
        st.geminiKeyLast4 = key.slice(-4);
        log(st, 'ok', 'Đã lưu Gemini API key (mã hoá, chỉ hiện đuôi che)');
      }
      markSaved(st, 'ai');
      const ai = geminiKeyInfo(st);
      extra = { geminiConfigured: ai.configured, geminiKeySource: ai.source, geminiKeyLast4: ai.last4, geminiModel: ai.model, savedAt: st.savedAt };
    } else if (b.action === 'testGemini') {
      const result = await testGemini(st, { text: b.text });
      const ai = geminiKeyInfo(st);
      extra = { geminiTest: result, geminiConfigured: ai.configured,
        geminiKeySource: ai.source, geminiKeyLast4: ai.last4, geminiModel: result.model };
      log(st, result.ok ? 'ok' : 'warn', result.ok
        ? `Test Gemini ai-host đạt · model ${result.model} · “${result.comments[0] || ''}”`
        : `Test Gemini chưa đạt · ${result.error || 'lỗi không rõ'}`);
    } else if (b.action === 'saveRule') {
      const fromText = String(b.fromText || '').trim();
      const toVariants = parseVariants(b.toVariants?.length ? b.toVariants : b.toText);
      if (!fromText || !toVariants.length) return send(400, { error: 'Nhập đủ Từ gốc và ít nhất 1 cách viết thay (nhiều cách ngăn bằng dấu /).' });
      if (b.id) {
        const r = st.rules.find(x => x.id === b.id);
        if (r) Object.assign(r, { fromText, toText: toVariants[0], toVariants, enabled: b.enabled !== false, updatedAt: now() });
      } else st.rules.push({ id: id(), fromText, toText: toVariants[0], toVariants, enabled: true, updatedAt: now() });
      markSaved(st, 'rules');
    } else if (b.action === 'deleteRule') {
      st.rules = st.rules.filter(x => x.id !== b.id); markSaved(st, 'rules');
    } else if (b.action === 'previewNormalize') {
      const page = b.pageId ? st.pages.find(p => p.id === b.pageId) : null;
      return send(200, { ok: true, text: normalize(b.text, st, page) });
    } else if (b.action === 'updateBank') {
      const x = st.bank.find(y => y.id === b.id);
      if (x) {
        if (b.text !== undefined) x.text = b.text;
        if (b.enabled !== undefined) x.enabled = b.enabled;
        if (b.used !== undefined) { x.used = b.used; x.usedAt = b.used ? now() : 0; }
        x.updatedAt = now(); markSaved(st, 'bank');
      }
    } else if (b.action === 'deleteBank') {
      st.bank = st.bank.filter(x => x.id !== b.id); markSaved(st, 'bank');
    } else if (b.action === 'updateQueue') {
      const q = st.queue.find(x => x.id === b.id);
      if (q && q.status === 'pending') { q.text = normalize(b.text, st, st.pages.find(p => p.id === q.pageId)); q.qc = null; }
    } else if (b.action === 'clearLogs') {
      st.logs = [];
    } else return send(400, { error: 'action lạ' });

    pruneAll(s);
    await save(s);
    return send(200, { ok: true, ...extra, fb: pubStream(w.fb, coordOpts(s, email)), tiktok: pubStream(w.tiktok, coordOpts(s, email)) });
  } catch (e) {
    if (isStateConflict(e)) return send(409, { error: 'State vừa thay đổi bởi tiến trình khác, hãy thử lại', retryable: true });
    return send(500, { error: String(e.message || e) });
  }
}
function pruneAll(s) {
  for (const email of Object.keys(s.data || {})) {
    for (const key of ['fb', 'tiktok']) if (s.data[email][key]) pruneStream(s.data[email][key]);
  }
}

export const _test = {
  normalize, hostComments, genQueue, dispatch, dispatchDue, parseFbId, resolveFbUrl, verifyFbLiveObject, classifyGraphError, extractFbCandidatesFromUrl, extractFbCandidatesFromHtml,
  encryptToken, decryptToken, isEncrypted, hashPassword, verifyPassword, legacyHash,
  makeSession, parseSession, streamDef, ws, pubStream, pruneStream, shouldUseBank,
  ratioWindow, nextScheduledAt, textKey, normalizeState, ACCOUNTS, isSkippableTranscript, verifyFbToken, hasPhrase, isStateConflict, strongEtag, addBankLines, dupGraphId, MAX_PAGES, MAX_PENDING,
  clampCommentLimit, transcriptCommentCount, clearSessionFlow, QUEUE_TTL_MS, DEFAULT_PENDING_CANCEL_AFTER_SEC, normalizePendingCancelAfterSec, pendingCancelAfterMs, cancelExpiredPending, cancelPendingComment, assignPageAtDispatch, unassignPendingPage, extractHostEntities, hostSpecificComments,
  analyzeHostTranscript, isCtaOnlyTranscript, isCtaNonsenseComment,
  MIN_COMMENTS_PER_TRANSCRIPT, MAX_COMMENTS_PER_TRANSCRIPT,
  geminiKeyInfo, validGeminiModel, markSaved, buildGeminiPrompt, normalizeServiceFocus, normalizeGeminiPrompt, DEFAULT_GEMINI_PROMPT, activeServiceFocus, normalizeServiceFocusList, activeServiceFocusList, primaryServiceFocus, pickServiceFocus, syncServiceFocus, serviceFocusComments, validateAiComments,
  generateAiHostComments, generateHostComments, pronounRoleError, qcComment, QC_THRESHOLD, DEFAULT_GEMINI_MODEL, pagePersonaStyle, hasTeencode, teencodeDensity, COMMON_ABBREVIATIONS, commentStructureKey, commentAspect, intentGateError, suggestedIntents, canonicalizeServiceTerms, strangeServiceTermError, bankStructureProfile, pickBankStructureExamples, structureSkeleton, isNearDuplicateStructure, isNearDuplicateText, isRecentDuplicateText, recentDuplicateError, choosePageForComment, queueSequenceItems, recheckBeforeDispatch, avoidRepeatPageBeforeDispatch,
  listGeminiModels, geminiFlashCandidates, testGemini,
  coordinationContext, coordinationStatus, coordinationLimits, activeLease,
  reserveCoordinationPage, releaseCoordinationLease, releaseCoordinationForAccount, pruneCoordination,
  parseTikTokLiveKey, tiktokUsername, streamCoordinationKey, pageCoordKey, claimTikTokJob,
  registerCoordinationTranscript, coordOwnerId, coordOwnerLabel,
  setStore(store) { storeOverride = store; },
  setMailSender(fn) { mailSenderOverride = fn; },
  adminOverview, mailConfigured, accountRole, adminEmails, safeMailError, sendAdminOtpEmail,
  setFetch(fn) { fetchOverride = fn; },
};
