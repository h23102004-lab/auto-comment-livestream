#!/usr/bin/env python3
"""Worker Auto Comment Livestream — tự chứa trong repo, không gọi file ngoài.

Hai chế độ:

1) transcript (mặc định): tự nghe livestream (yt-dlp + ffmpeg + STT
   faster-whisper/PhoWhisper qua stt_pipeline.py) rồi đẩy transcript lên web.
   Fallback khi thiếu công cụ STT: đọc transcript từ file/stdin.

     WORKER_KEY=... python3 worker.py --email <email> --stream fb --url <link-live>
     WORKER_KEY=... python3 worker.py --email <email> --transcript-file transcript.txt
     cat transcript.txt | WORKER_KEY=... python3 worker.py --email <email> --stdin

2) TikTok gửi thật qua worker trình duyệt (mỗi tài khoản 1 profile đăng nhập
   sẵn, người dùng tự đăng nhập trong profile — không mật khẩu qua chat/code):
     python3 worker.py --mode tiktok-login --account <ten-tai-khoan>   # mở browser đăng nhập tay
     python3 worker.py --mode tiktok-check --account <ten-tai-khoan>   # kiểm tra phiên đăng nhập
     WORKER_KEY=... python3 worker.py --mode tiktok-live --email <email> \
         --url <link-live-tiktok> --send-real   # nghe host STT + poll + gửi thật
     WORKER_KEY=... python3 worker.py --mode tiktok-browser --email <email> \
         --send-real --use-playwright           # chỉ poll/gửi, transcript nơi khác
   Không --send-real = dry-run, ack status=dry_run, không giả vờ đã gửi.
   Web đang dry-run thì worker cũng không gửi thật dù có --send-real.

Độ bền cho phiên dài 3-4 tiếng:
  - Mọi call API (push transcript / poll / ack / config / heartbeat) đều
    retry exponential backoff + jitter khi rớt mạng hoặc server 429/5xx.
  - Lỗi từng chunk/job/ack không crash phiên: transcript push hỏng được giữ
    trong bộ đệm và đẩy lại; ack hỏng được giữ và ack lại ở vòng sau, job đã
    thực thi không bị thực thi lại (chống gửi trùng).
  - Heartbeat định kỳ; cấu hình chunk/engine/commentsPerChunk lấy từ API
    action workerConfig (backend chưa có thì dùng mặc định/CLI, không lỗi).

Bảo mật: WORKER_KEY chỉ đọc từ biến môi trường, không nhận qua CLI (tránh lộ
trong `ps`), không ghi vào log. Không token/mật khẩu nào nằm trong code/log.
"""
import argparse
import collections
import http.client
import importlib
import json
import os
import random
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stt_pipeline

DEFAULT_API = "https://auto-comment-livestream.vercel.app"
DEFAULT_CHUNK_SEC = stt_pipeline.DEFAULT_CHUNK_SEC
DEFAULT_ENGINE = stt_pipeline.DEFAULT_ENGINE
DEFAULT_COMMENTS_PER_CHUNK = 2  # trần 1–2: transcript ngắn 1, dài/nhiều ý 2
RETRYABLE_HTTP = {408, 425, 429, 500, 502, 503, 504}


def log(msg):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


class ApiError(RuntimeError):
    def __init__(self, message, status=None, retryable=False):
        super().__init__(message)
        self.status = status
        self.retryable = retryable


def payload_should_stop(payload):
    """Backend báo tool đã tắt hẳn -> worker nghe host phải tự tắt.

    Chỉ 'stopped' mới tắt; 'paused' vẫn nghe CC chờ chạy lại.
    """
    if not isinstance(payload, dict):
        return False
    if payload.get("workerShouldStop") is True:
        return True
    cfg = payload.get("config") if isinstance(payload.get("config"), dict) else {}
    if cfg.get("workerShouldStop") is True:
        return True
    return (payload.get("runState") == "stopped"
            or payload.get("workerDesiredState") == "stopped"
            or cfg.get("runState") == "stopped"
            or cfg.get("workerDesiredState") == "stopped")


class WorkerConfig:
    """Cấu hình worker: mặc định < API workerConfig < CLI ghi đè."""

    def __init__(self, chunk_sec=DEFAULT_CHUNK_SEC, engine=DEFAULT_ENGINE,
                 comments_per_chunk=DEFAULT_COMMENTS_PER_CHUNK, reset_at=0):
        self.chunk_sec = stt_pipeline.clamp_chunk(chunk_sec)
        self.engine = stt_pipeline.normalize_engine(engine)
        try:
            self.reset_at = int(reset_at or 0)
        except (TypeError, ValueError):
            self.reset_at = 0
        try:
            self.comments_per_chunk = max(1, min(2, int(comments_per_chunk)))
        except (TypeError, ValueError):
            self.comments_per_chunk = DEFAULT_COMMENTS_PER_CHUNK

    def __repr__(self):
        return ("WorkerConfig(chunk_sec=%r, engine=%r, comments_per_chunk=%r, reset_at=%r)"
                % (self.chunk_sec, self.engine, self.comments_per_chunk, self.reset_at))

    @classmethod
    def from_api_payload(cls, payload, base=None):
        """Bóc cấu hình từ payload workerConfig với nhiều tên field khả dĩ.

        Backend đang vá song song nên chấp nhận cả dạng phẳng
        {autoChunkSec, autoSttEngine, autoCommentsPerChunk} lẫn lồng trong
        config/settings/stream/state. Field thiếu -> giữ giá trị base.
        """
        base = base or cls()
        if not isinstance(payload, dict):
            return base
        scopes = [payload]
        for key in ("config", "settings", "stream", "state", "workerConfig"):
            if isinstance(payload.get(key), dict):
                scopes.append(payload[key])

        def pick(*names):
            for scope in scopes:
                for name in names:
                    if scope.get(name) not in (None, ""):
                        return scope[name]
            return None

        chunk = pick("autoChunkSec", "chunkSec", "chunkSeconds", "chunk")
        engine = pick("autoSttEngine", "sttEngine", "engine")
        comments = pick("autoCommentsPerChunk", "commentsPerChunk",
                        "commentsPerTranscript")
        reset_at = pick("resetAt", "reset_at")
        return cls(
            chunk_sec=chunk if chunk is not None else base.chunk_sec,
            engine=engine if engine is not None else base.engine,
            comments_per_chunk=(comments if comments is not None
                                else base.comments_per_chunk),
            reset_at=reset_at if reset_at is not None else base.reset_at)


def normalize_job(raw):
    """Chuẩn hoá một job từ workerPoll (nhiều tên field khả dĩ)."""
    if not isinstance(raw, dict):
        return None
    job_id = raw.get("id") or raw.get("jobId") or raw.get("queueId")
    text = raw.get("text") or raw.get("comment") or raw.get("message") or ""
    if job_id in (None, ""):
        return None
    return {
        "id": str(job_id),
        "text": str(text),
        "liveUrl": raw.get("liveUrl") or raw.get("url") or raw.get("streamUrl") or "",
        "pageId": raw.get("pageId") or "",
        "pageName": raw.get("pageName") or "",
        "claimId": raw.get("claimId") or "",
        "dryRun": bool(raw.get("dryRun")),
        "idempotencyKey": raw.get("idempotencyKey") or "",
        "raw": raw,
    }


def extract_jobs(payload):
    if not isinstance(payload, dict):
        return []
    items = None
    for key in ("jobs", "items", "queue", "pending"):
        if isinstance(payload.get(key), list):
            items = payload[key]
            break
    if items is None and isinstance(payload.get("job"), dict):
        items = [payload["job"]]
    jobs = [normalize_job(item) for item in (items or [])]
    for job in jobs:
        if job:
            if not job["liveUrl"]:
                job["liveUrl"] = payload.get("liveUrl") or ""
            if payload.get("dryRun"):
                job["dryRun"] = True
    return [job for job in jobs if job]


class ApiClient:
    """Client API web với retry exponential backoff cho mọi action worker."""

    def __init__(self, api, key, email, stream, opener=None, timeout=30,
                 max_retries=5, backoff_base=1.0, backoff_max=60.0,
                 sleep=time.sleep, jitter=random.uniform):
        self.api = (api or DEFAULT_API).rstrip("/")
        self._key = key
        self.email = email
        self.stream = stream
        self.opener = opener or urllib.request.urlopen
        self.timeout = timeout
        self.max_retries = max(0, int(max_retries))
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self.sleep = sleep
        self.jitter = jitter
        self._heartbeat_supported = None  # None=chưa thử, False=backend chưa có

    def sanitize(self, text):
        """Không bao giờ để WORKER_KEY lọt vào log/thông báo lỗi."""
        text = str(text)
        if self._key:
            text = text.replace(self._key, "***")
        return text

    def _backoff_delay(self, attempt):
        delay = min(self.backoff_max, self.backoff_base * (2 ** attempt))
        return delay + self.jitter(0, delay * 0.25)

    def call(self, action, _retries=None, **fields):
        """POST {action, key, email, stream, ...} tới /api/app, có retry."""
        retries = self.max_retries if _retries is None else max(0, int(_retries))
        body = {"action": action, "key": self._key,
                "email": self.email, "stream": self.stream}
        body.update(fields)
        data = json.dumps(body).encode("utf-8")
        last_error = None
        for attempt in range(retries + 1):
            req = urllib.request.Request(
                self.api + "/api/app", data=data,
                headers={"Content-Type": "application/json", "Accept-Encoding": "identity"})
            try:
                with self.opener(req, timeout=self.timeout) as resp:
                    payload = json.loads(resp.read().decode("utf-8") or "{}")
            except urllib.error.HTTPError as exc:
                detail = ""
                payload = {}
                try:
                    payload = json.loads(exc.read().decode("utf-8") or "{}")
                    detail = payload.get("error", "")
                except Exception:
                    pass
                # 409 xung đột state (ETag) server đánh dấu retryable -> thử lại;
                # 409 claim lệch/không dispatching không có cờ -> không retry.
                retryable = exc.code in RETRYABLE_HTTP or (
                    exc.code == 409 and isinstance(payload, dict)
                    and payload.get("retryable") is True)
                last_error = ApiError(
                    self.sanitize("API %s HTTP %s %s" % (action, exc.code, detail)),
                    status=exc.code, retryable=retryable)
                if not retryable:
                    raise last_error
            except (urllib.error.URLError, OSError, TimeoutError, http.client.IncompleteRead) as exc:
                last_error = ApiError(
                    self.sanitize("API %s lỗi mạng: %s" % (action, exc)),
                    retryable=True)
            except (ValueError, UnicodeDecodeError):
                last_error = ApiError("API %s trả dữ liệu không phải JSON" % action,
                                      retryable=True)
            else:
                if isinstance(payload, dict) and payload.get("error") \
                        and payload.get("ok") is not True:
                    raise ApiError(self.sanitize(
                        "API %s báo lỗi: %s" % (action, payload["error"])))
                return payload
            if attempt < retries:
                delay = self._backoff_delay(attempt)
                log("%s (thử lại %d/%d sau %.1fs)"
                    % (last_error, attempt + 1, retries, delay))
                self.sleep(delay)
        raise last_error

    # --- Các action worker ---------------------------------------------------

    def push_transcript(self, text, config=None, chunk_id=None):
        # chunkId cố định cho 1 chunk: retry sau khi server đã xử lý mà mất
        # phản hồi sẽ bị backend dedupe, không sinh comment trùng.
        fields = {"text": text, "chunkId": chunk_id or uuid.uuid4().hex}
        if config is not None:
            fields.update({
                "chunkSec": config.chunk_sec,
                "autoChunkSec": config.chunk_sec,
                "sttEngine": config.engine,
                "autoSttEngine": config.engine,
                "commentsPerChunk": config.comments_per_chunk,
                "autoCommentsPerChunk": config.comments_per_chunk,
                "resetAt": getattr(config, "reset_at", 0),
            })
        return self.call("workerTranscript", **fields)

    def fetch_config(self, base=None):
        """workerConfig; backend chưa có/lỗi -> trả base/mặc định, không raise."""
        base = base or WorkerConfig()
        try:
            payload = self.call("workerConfig")
        except Exception as exc:
            log("Không lấy được workerConfig (%s), dùng cấu hình hiện tại: %s"
                % (self.sanitize(exc), base))
            return base
        return WorkerConfig.from_api_payload(payload, base=base)

    def poll_jobs(self, limit=5):
        return extract_jobs(self.call("workerPoll", limit=limit))

    def ack_job(self, job_id, status, ok, error="", external_id="",
                claim_id=""):
        return self.call(
            "workerAck", jobId=str(job_id), id=str(job_id), status=status,
            claimId=str(claim_id or ""),
            ok=bool(ok), dryRun=(status == "dry_run"),
            error=self.sanitize(error)[:500], externalId=str(external_id or ""))

    def heartbeat(self, status="running", info=None):
        """Heartbeat; backend chưa có workerHeartbeat thì ping workerConfig
        (vừa giữ nhịp vừa làm mới cấu hình). Trả payload hoặc None."""
        if self._heartbeat_supported is not False:
            try:
                payload = self.call("workerHeartbeat", _retries=1,
                                    status=status, info=info or {})
                self._heartbeat_supported = True
                return payload
            except ApiError as exc:
                if exc.status in (400, 404):
                    self._heartbeat_supported = False
                else:
                    log("Heartbeat lỗi: %s" % self.sanitize(exc))
                    return None
            except Exception as exc:
                log("Heartbeat lỗi: %s" % self.sanitize(exc))
                return None
        try:
            return self.call("workerConfig", _retries=1)
        except Exception as exc:
            log("Heartbeat (workerConfig) lỗi: %s" % self.sanitize(exc))
            return None


class HeartbeatThread(threading.Thread):
    """Nhịp tim nền cho phiên dài; lỗi heartbeat không bao giờ giết phiên."""

    def __init__(self, client, interval_sec, status="running",
                 on_config=None, base_config=None, exit_on_stop=True):
        super().__init__(daemon=True, name="worker-heartbeat")
        self.client = client
        self.interval = max(5, int(interval_sec))
        self.status = status
        self.on_config = on_config
        self.base_config = base_config
        self.exit_on_stop = exit_on_stop
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run(self):
        while not self._stop_event.wait(self.interval):
            try:
                payload = self.client.heartbeat(status=self.status)
                if self.exit_on_stop and payload_should_stop(payload):
                    log("Tool đã tắt hẳn — worker nghe host tự tắt theo tool.")
                    os._exit(0)
                if payload is not None and self.on_config is not None:
                    self.on_config(WorkerConfig.from_api_payload(
                        payload, base=self.base_config))
            except Exception:
                pass


# --- Chế độ transcript --------------------------------------------------------

def run_transcript_mode(client, config, source, heartbeat_sec=30,
                        buffer_size=100, use_heartbeat_thread=True,
                        config_holder=None, cli_overrides=None):
    """Đẩy từng transcript từ source (iterable text) lên web, không crash.

    Push hỏng sau retry -> giữ trong bộ đệm (giới hạn buffer_size, tràn thì
    bỏ bản cũ nhất) và đẩy lại trước transcript kế tiếp / cuối phiên.
    Trả dict thống kê {pushed, buffered, dropped}.
    """
    state = config_holder if config_holder is not None else {"config": config}
    state["config"] = config
    stats = {"pushed": 0, "buffered": 0, "dropped": 0, "stopped_by_tool": False}
    pending = collections.deque()

    def apply_config(new_config):
        # CLI ghi đè đã được main() áp sau khi fetch; ở đây chỉ nhận bản mới
        # từ heartbeat nếu nó khác, để chunk kế tiếp dùng cấu hình mới nhất.
        if new_config is not None:
            if cli_overrides is not None:
                new_config = apply_cli_overrides(new_config, cli_overrides)
            state["config"] = new_config

    thread = None
    if use_heartbeat_thread and heartbeat_sec:
        thread = HeartbeatThread(client, heartbeat_sec, status="transcript",
                                 on_config=apply_config, base_config=config)
        thread.start()

    def flush_pending():
        while pending:
            text, chunk_id, queued_at, queued_reset_at = pending[0]
            if queued_reset_at < getattr(state["config"], "reset_at", 0):
                pending.popleft(); stats["dropped"] += 1
                log("Bỏ transcript đệm trước lần Đặt lại (tránh comment theo nội dung cũ).")
                continue
            if time.time() - queued_at > 300:  # transcript cũ >5 phút: bỏ, tránh comment lạc phiên
                pending.popleft(); stats["dropped"] += 1
                log("Bỏ transcript đệm quá 5 phút (tránh sinh comment lạc ngữ cảnh).")
                continue
            try:
                client.push_transcript(text, config=state["config"], chunk_id=chunk_id)
            except Exception as exc:
                log("Đẩy lại transcript đệm vẫn lỗi: %s" % client.sanitize(exc))
                return False
            pending.popleft()
            stats["pushed"] += 1
        return True

    try:
        for text in source:
            text = (text or "").strip()
            if not text:
                continue
            flush_pending()
            chunk_id = uuid.uuid4().hex
            try:
                result = client.push_transcript(text, config=state["config"], chunk_id=chunk_id)
                if payload_should_stop(result):
                    stats["stopped_by_tool"] = True
                    log("Tool đã tắt hẳn — worker nghe host dừng, không đẩy transcript nữa.")
                    break
                stats["pushed"] += 1
                log("Đã đẩy transcript (%d ký tự) -> %s"
                    % (len(text), client.sanitize(result)[:200]))
            except Exception as exc:
                if len(pending) >= buffer_size:
                    pending.popleft()
                    stats["dropped"] += 1
                    log("Bộ đệm transcript đầy, bỏ bản cũ nhất.")
                pending.append((text, chunk_id, time.time(),
                                getattr(state["config"], "reset_at", 0)))
                log("Push transcript lỗi, đã đệm để đẩy lại: %s"
                    % client.sanitize(exc))
        if not stats.get("stopped_by_tool"):
            flush_pending()
    finally:
        if thread is not None:
            thread.stop()
    stats["buffered"] = len(pending)
    return stats


def transcript_source(args, config_holder, deadline):
    """Chọn nguồn transcript: file / stdin / tự nghe livestream bằng STT."""
    if args.transcript_file:
        handle = open(args.transcript_file, "r", encoding="utf-8")
        return stt_pipeline.iter_transcript_lines(handle)
    if args.stdin or args.url == "-":
        return stt_pipeline.iter_transcript_lines(sys.stdin)
    if not args.url:
        raise SystemExit("Thiếu --url <link-live> (hoặc --transcript-file / --stdin).")
    stt_pipeline.require_pipeline(config_holder["config"].engine)
    return stt_pipeline.iter_transcripts(
        args.url,
        chunk_sec=config_holder["config"].chunk_sec,
        engine=config_holder["config"].engine,
        loops=args.loops or 0,
        deadline=deadline,
        config_provider=lambda: (config_holder["config"].chunk_sec,
                                 config_holder["config"].engine),
        reset_provider=lambda: getattr(config_holder["config"], "reset_at", 0),
        log=log)


# --- Chế độ TikTok browser -----------------------------------------------------

def load_browser_hook(spec):
    """'module:ham' -> callable(job) -> dict/bool. Hook là điểm nối duy nhất
    cho browser automation; worker không tự đăng nhập hay giữ mật khẩu."""
    if not spec or ":" not in spec:
        raise ValueError("--browser-hook phải dạng module:ham")
    module_name, func_name = spec.rsplit(":", 1)
    module = importlib.import_module(module_name)
    hook = getattr(module, func_name)
    if not callable(hook):
        raise ValueError("Hook %s không gọi được" % spec)
    return hook


# --- TikTok gửi thật qua trình duyệt -------------------------------------------
# TikTok không có API công khai để đăng bình luận live thay người xem, nên
# đường gửi thật là trình duyệt thật với profile đã đăng nhập sẵn từng tài
# khoản. Worker không giữ mật khẩu: phiên nằm trong profile do người dùng
# tự đăng nhập (--mode tiktok-login), kiểm tra bằng --mode tiktok-check.

TIKTOK_COMMENT_SELECTORS = [
    '[data-e2e="comment-input"]',
    'div[contenteditable="true"][placeholder*="comment" i]',
    'div[contenteditable="true"][placeholder*="bình luận" i]',
    'textarea[placeholder*="comment" i]',
    'textarea[placeholder*="bình luận" i]',
    'input[placeholder*="comment" i]',
    'input[placeholder*="bình luận" i]',
    '[contenteditable="true"]',
]
TIKTOK_SEND_SELECTORS = [
    '[data-e2e="comment-post"]',
    'button[aria-label*="post" i]',
    'button[aria-label*="gửi" i]',
    'button[aria-label*="send" i]',
]
DEFAULT_PROFILE_ROOT = os.environ.get(
    "TIKTOK_PROFILE_ROOT",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "tiktok-profiles"))


class TikTokLoginRequired(RuntimeError):
    pass


class TikTokNeedsReview(RuntimeError):
    """Đã bấm gửi nhưng không kiểm chứng được — không tự gửi lại gây trùng."""
    pass


def account_slug(name):
    slug = re.sub(r"[^a-z0-9._-]+", "-", str(name or "default").strip().lower())
    return slug.strip("-.") or "default"


def proxy_from_env(environ=None):
    """Proxy egress cho Chromium từ https_proxy (không log credential)."""
    environ = os.environ if environ is None else environ
    raw = (environ.get("TIKTOK_BROWSER_PROXY") or environ.get("https_proxy")
           or environ.get("HTTPS_PROXY") or "")
    if not raw:
        return None
    parts = urllib.parse.urlsplit(raw)
    if not parts.hostname:
        return None
    proxy = {"server": "%s://%s:%s" % (parts.scheme or "http", parts.hostname,
                                       parts.port or 3128)}
    if parts.username:
        proxy["username"] = urllib.parse.unquote(parts.username)
    if parts.password:
        proxy["password"] = urllib.parse.unquote(parts.password)
    return proxy


def _locator_text(locator):
    try:
        return (locator.inner_text(timeout=1000) or "").strip()
    except Exception:
        pass
    try:
        return (locator.input_value(timeout=1000) or "").strip()
    except Exception:
        return ""


def find_comment_box(page, timeout_ms=30000):
    """Tìm ô bình luận live; không thấy -> phân biệt chưa đăng nhập/live kết thúc."""
    deadline = time.time() + timeout_ms / 1000
    while True:
        for selector in TIKTOK_COMMENT_SELECTORS:
            box = page.locator(selector).first
            try:
                if box.is_visible(timeout=500):
                    return box
            except Exception:
                continue
        if time.time() >= deadline:
            break
        try:
            page.keyboard.press("Escape")  # đóng modal đăng nhập/gợi ý che ô chat
        except Exception:
            pass
        page.wait_for_timeout(1000)
    body = ""
    try:
        body = page.locator("body").inner_text(timeout=3000).lower()
    except Exception:
        pass
    if any(k in body for k in ("log in", "đăng nhập", "sign up", "đăng ký")):
        raise TikTokLoginRequired(
            "Profile chưa đăng nhập TikTok hoặc phiên hết hạn — chạy "
            "--mode tiktok-login --account <tên tài khoản> để đăng nhập lại.")
    raise RuntimeError(
        "Không thấy ô bình luận live TikTok (live có thể đã kết thúc, "
        "tắt bình luận, hoặc giao diện đổi selector).")


def send_comment_on_page(page, text, verify_timeout_ms=6000):
    """Gõ + gửi 1 comment trên trang live đang mở, kiểm chứng đã lên.

    Đã bấm Enter/nút gửi mà không kiểm chứng được -> TikTokNeedsReview
    (terminal phía backend), tuyệt đối không retry tự động gây trùng.
    """
    box = find_comment_box(page)
    box.click(timeout=10000)
    page.keyboard.type(text, delay=35)
    if text.strip() not in _locator_text(box) and _locator_text(box) == "":
        # contenteditable một số bản TikTok nuốt keyboard.type khi chưa focus thật
        box.fill(text)
    sent_click = False
    try:
        page.keyboard.press("Enter")
        sent_click = True
        deadline = time.time() + verify_timeout_ms / 1000
        while time.time() < deadline:
            if _locator_text(box) == "":
                return {"ok": True, "status": "sent", "externalId": ""}
            page.wait_for_timeout(400)
        # Enter không gửi (một số layout cần nút gửi): bấm nút gửi nếu có
        for selector in TIKTOK_SEND_SELECTORS:
            btn = page.locator(selector).first
            try:
                if btn.is_visible(timeout=500):
                    btn.click(timeout=5000)
                    deadline = time.time() + verify_timeout_ms / 1000
                    while time.time() < deadline:
                        if _locator_text(box) == "":
                            return {"ok": True, "status": "sent", "externalId": ""}
                        page.wait_for_timeout(400)
                    break
            except Exception:
                continue
    except TikTokNeedsReview:
        raise
    except Exception as exc:
        if sent_click:
            raise TikTokNeedsReview(
                "Đã bấm gửi nhưng lỗi khi kiểm chứng (%s) — kiểm tra live "
                "trước khi gửi lại tay." % exc)
        raise
    raise TikTokNeedsReview(
        "Đã bấm gửi nhưng ô bình luận chưa trống — comment có thể đã lên "
        "hoặc bị TikTok chặn; kiểm tra live trước khi gửi lại tay.")


class TikTokBrowserHook:
    """Giữ phiên browser xuyên suốt phiên live, profile riêng từng tài khoản.

    job.pageName/pageId quyết định profile: <profile_root>/<slug-tài-khoản>.
    Cùng tài khoản + cùng live thì tái dùng trang đang mở, không mở/đóng
    browser mỗi comment (chậm + dễ bị TikTok soi phiên mới liên tục).
    """

    def __init__(self, profile_root=None, headless=True, single_profile=None):
        self.profile_root = profile_root or DEFAULT_PROFILE_ROOT
        self.single_profile = single_profile or ""
        self.headless = headless
        self._pw = None
        self._sessions = {}  # slug -> {context, page, liveUrl}

    def profile_dir(self, account):
        if self.single_profile:
            return self.single_profile
        return os.path.join(self.profile_root, account_slug(account))

    def _ensure_pw(self):
        if self._pw is None:
            try:
                from playwright.sync_api import sync_playwright
            except ImportError:
                raise RuntimeError(
                    "Thiếu package playwright (pip install -r requirements.txt "
                    "rồi playwright install chromium).")
            self._pw = sync_playwright().start()
        return self._pw

    def session_page(self, account, live_url):
        slug = account_slug(account)
        sess = self._sessions.get(slug)
        if sess is None:
            pw = self._ensure_pw()
            profile = self.profile_dir(account)
            os.makedirs(profile, exist_ok=True)
            proxy = proxy_from_env()
            context = pw.chromium.launch_persistent_context(
                profile, headless=self.headless,
                proxy=proxy, ignore_https_errors=bool(proxy),
                viewport={"width": 1280, "height": 900},
                locale="vi-VN")
            page = context.pages[0] if context.pages else context.new_page()
            sess = {"context": context, "page": page, "liveUrl": ""}
            self._sessions[slug] = sess
            log("TikTok browser: mở profile tài khoản %s (headless=%s)"
                % (slug, self.headless))
        if live_url and sess["liveUrl"] != live_url:
            sess["page"].goto(live_url, wait_until="domcontentloaded",
                              timeout=60000)
            sess["page"].wait_for_timeout(3000)
            sess["liveUrl"] = live_url
        return sess["page"]

    def __call__(self, job):
        if not job.get("liveUrl"):
            raise RuntimeError("Job không có liveUrl để mở phòng live TikTok.")
        account = job.get("username") or job.get("pageName") or job.get("pageId") or "default"
        page = self.session_page(account, job["liveUrl"])
        return send_comment_on_page(page, job["text"])

    def check_login(self, account):
        """Mở TikTok bằng profile, trả True nếu thấy dấu hiệu đã đăng nhập."""
        page = self.session_page(account, "https://www.tiktok.com/")
        page.wait_for_timeout(3000)
        for selector in ('[data-e2e="profile-icon"]', 'a[href^="/@"]',
                         '[data-e2e="nav-profile"]'):
            try:
                if page.locator(selector).first.is_visible(timeout=1500):
                    return True
            except Exception:
                continue
        return False

    def close(self):
        for sess in self._sessions.values():
            try:
                sess["context"].close()
            except Exception:
                pass
        self._sessions.clear()
        if self._pw is not None:
            try:
                self._pw.stop()
            except Exception:
                pass
            self._pw = None


def playwright_tiktok_hook(profile_dir):
    """Tương thích cũ: 1 profile cố định cho mọi job."""
    return TikTokBrowserHook(single_profile=profile_dir)


def execute_job(job, send_real, hook):
    """Thực thi 1 job -> (status, ok, error, external_id). Không giả gửi thật."""
    if not send_real or job.get("dryRun"):
        # Web dry-run là chốt an toàn cuối: worker có --send-real cũng không gửi
        log("DRY-RUN job %s: không gửi thật (%d ký tự)"
            % (job["id"], len(job["text"])))
        return "dry_run", False, "dry-run: chưa gửi thật", ""
    if hook is None:
        return ("failed", False,
                "chưa cấu hình hook trình duyệt (--browser-hook hoặc "
                "--use-playwright), không gửi được", "")
    try:
        result = hook(job)
    except TikTokNeedsReview as exc:
        return "needs_review", False, str(exc), ""
    except Exception as exc:
        return "failed", False, "%s: %s" % (type(exc).__name__, exc), ""
    if isinstance(result, dict):
        ok = bool(result.get("ok", True))
        status = str(result.get("status") or ("sent" if ok else "failed"))
        return status, ok, str(result.get("error", "")), str(
            result.get("externalId") or result.get("external_id") or "")
    if result:
        return "sent", True, "", ""
    return "failed", False, "hook trả về kết quả không thành công", ""


def run_tiktok_mode(client, send_real=False, hook=None, poll_sec=10,
                    heartbeat_sec=30, deadline=None, once=False,
                    limit=5, sleep=time.sleep, ack_dry_run=True):
    """Vòng poll -> thực thi -> ack. Lỗi poll/ack/job đều không crash phiên.

    Job đã thực thi mà ack hỏng: giữ ack trong hàng chờ, vòng sau ack lại,
    tuyệt đối không thực thi lại (chống comment trùng khi gửi thật).
    """
    stats = {"polled": 0, "executed": 0, "acked": 0, "dry_run": 0,
             "failed": 0, "needs_review": 0, "ack_pending": 0,
             "stopped_by_tool": False}
    pending_acks = {}   # job_id -> (status, ok, error, external_id)
    executed_ids = set()
    last_heartbeat = 0.0

    def flush_acks():
        for job_id in list(pending_acks):
            status, ok, error, external_id, *rest = pending_acks[job_id]
            try:
                client.ack_job(job_id, status, ok, error=error,
                               external_id=external_id,
                               claim_id=rest[0] if rest else "")
            except Exception as exc:
                if getattr(exc, "status", None) in (404, 409):
                    # Job không còn tồn tại/claim đã đổi: ack lại vô hạn không ích gì
                    log("Ack job %s bị từ chối vĩnh viễn (%s), bỏ ack."
                        % (job_id, client.sanitize(exc)))
                    del pending_acks[job_id]; executed_ids.discard(job_id)
                    continue
                log("Ack job %s vẫn lỗi, giữ lại vòng sau: %s"
                    % (job_id, client.sanitize(exc)))
                continue
            del pending_acks[job_id]; executed_ids.discard(job_id)
            stats["acked"] += 1

    while True:
        if deadline is not None and time.time() >= deadline:
            break
        now = time.time()
        if heartbeat_sec and now - last_heartbeat >= heartbeat_sec:
            last_heartbeat = now
            try:
                hb = client.heartbeat(status="tiktok-browser")
                if payload_should_stop(hb):
                    stats["stopped_by_tool"] = True
                    log("Tool đã tắt hẳn — worker TikTok tự tắt theo tool.")
                    break
            except Exception:
                pass
        flush_acks()
        try:
            jobs = client.poll_jobs(limit=limit)
        except Exception as exc:
            log("Poll job lỗi (đã retry), nghỉ rồi poll lại: %s"
                % client.sanitize(exc))
            jobs = []
            if once:
                break
            sleep(max(1, poll_sec))
            continue
        stats["polled"] += len(jobs)
        for job in jobs:
            if job["id"] in executed_ids:
                continue  # đã làm, chỉ chờ ack lại ở flush_acks
            status, ok, error, external_id = execute_job(job, send_real, hook)
            executed_ids.add(job["id"])
            stats["executed"] += 1
            if status == "dry_run":
                stats["dry_run"] += 1
                if not ack_dry_run:
                    continue
            if status == "needs_review":
                stats["needs_review"] += 1
            elif not ok and status != "dry_run":
                stats["failed"] += 1
            pending_acks[job["id"]] = (status, ok, error, external_id, job.get("claimId", ""))
            log("Job %s -> %s" % (job["id"], status))
        flush_acks()
        if once:
            break
        if not jobs:
            sleep(max(1, poll_sec))
    flush_acks()
    stats["ack_pending"] = len(pending_acks)
    return stats


def run_tiktok_login_mode(args):
    """Đăng nhập tay / kiểm tra phiên từng tài khoản TikTok trong profile riêng.

    Không nhận mật khẩu qua CLI/chat: người dùng tự đăng nhập trong cửa sổ
    browser mở ra (headed; máy không màn hình thì chạy dưới xvfb/VNC).
    """
    account = args.account or "default"
    hook = TikTokBrowserHook(profile_root=args.profile_root,
                             headless=(args.mode == "tiktok-check" and not args.headed))
    try:
        if args.mode == "tiktok-check":
            ok = hook.check_login(account)
            log("Tài khoản %s: %s" % (account, "ĐÃ đăng nhập" if ok else
                "CHƯA đăng nhập — chạy --mode tiktok-login --account %s" % account))
            return 0 if ok else 3
        page = hook.session_page(account, "https://www.tiktok.com/login")
        log("Đã mở TikTok login cho tài khoản %s. Đăng nhập tay trong cửa sổ "
            "browser, chờ tối đa %ds..." % (account, args.login_wait_sec))
        waited = 0
        while waited < args.login_wait_sec:
            page.wait_for_timeout(5000)
            waited += 5
            if hook.check_login(account):
                log("Tài khoản %s đăng nhập thành công, profile đã lưu tại %s"
                    % (account, hook.profile_dir(account)))
                return 0
        log("Hết thời gian chờ đăng nhập tài khoản %s." % account)
        return 3
    finally:
        hook.close()


# --- CLI -----------------------------------------------------------------------

def build_parser():
    ap = argparse.ArgumentParser(
        description="Worker Auto Comment Livestream (transcript / tiktok-browser)")
    ap.add_argument("--mode", choices=["transcript", "tiktok-browser", "tiktok-live",
                                     "tiktok-login", "tiktok-check"],
                    default="transcript")
    ap.add_argument("--api", default=os.environ.get("WORKER_API", DEFAULT_API))
    ap.add_argument("--email", default=os.environ.get("WORKER_EMAIL", ""),
                    help="email tài khoản trên web")
    ap.add_argument("--stream", choices=["fb", "tiktok"], default=None,
                    help="mặc định fb (transcript) / tiktok (tiktok-browser)")
    ap.add_argument("--url", default="", help="link livestream (hoặc '-' = stdin)")
    ap.add_argument("--transcript-file", default="",
                    help="fallback: đọc transcript từ file, mỗi dòng một đoạn")
    ap.add_argument("--stdin", action="store_true",
                    help="fallback: đọc transcript từ stdin, mỗi dòng một đoạn")
    ap.add_argument("--minutes", type=int, default=240,
                    help="thời lượng phiên tối đa (phút), 0 = không giới hạn")
    ap.add_argument("--loops", type=int, default=0,
                    help="số chunk STT tối đa, 0 = theo --minutes")
    ap.add_argument("--chunk", type=int, default=None,
                    help="ghi đè chunk giây (mặc định lấy từ workerConfig)")
    ap.add_argument("--engine", choices=list(stt_pipeline.ENGINES), default=None,
                    help="ghi đè STT engine (mặc định lấy từ workerConfig)")
    ap.add_argument("--comments-per-chunk", type=int, default=None,
                    help="trần comment/chunk 1–2, transcript dài mới sinh 2 (mặc định từ workerConfig)")
    ap.add_argument("--heartbeat-sec", type=int, default=30,
                    help="nhịp heartbeat; backend dùng nhịp này quét comment tới giờ (thay cron)")
    ap.add_argument("--poll-sec", type=int, default=10,
                    help="giãn cách poll job TikTok khi hàng đợi trống")
    ap.add_argument("--poll-limit", type=int, default=5)
    ap.add_argument("--once", action="store_true",
                    help="tiktok-browser: poll một vòng rồi thoát")
    ap.add_argument("--max-retries", type=int, default=5,
                    help="số lần retry mỗi call API (exponential backoff)")
    ap.add_argument("--backoff-base", type=float, default=1.0)
    ap.add_argument("--backoff-max", type=float, default=60.0)
    ap.add_argument("--send-real", action="store_true",
                    help="tiktok-browser: gửi comment thật qua hook trình duyệt "
                         "(mặc định dry-run, không gửi)")
    ap.add_argument("--browser-hook", default=os.environ.get("TIKTOK_BROWSER_HOOK", ""),
                    help="hook gửi comment dạng module:ham, nhận job dict")
    ap.add_argument("--use-playwright", action="store_true",
                    help="dùng hook Playwright tích hợp (cần profile đã đăng nhập)")
    ap.add_argument("--playwright-profile",
                    default=os.environ.get("TIKTOK_PROFILE_DIR", ""),
                    help="thư mục profile trình duyệt đã đăng nhập TikTok")
    ap.add_argument("--no-ack-dry-run", action="store_true",
                    help="dry-run thì không ack (job ở lại hàng đợi phía web)")
    ap.add_argument("--profile-root", default=DEFAULT_PROFILE_ROOT,
                    help="thư mục gốc profile TikTok, mỗi tài khoản 1 thư mục con")
    ap.add_argument("--account", default="",
                    help="tên tài khoản TikTok cho tiktok-login/tiktok-check "
                         "(khớp tên tài khoản trên web để dùng đúng profile)")
    ap.add_argument("--headed", action="store_true",
                    help="mở browser có giao diện (đăng nhập tay); mặc định headless khi gửi")
    ap.add_argument("--login-wait-sec", type=int, default=300,
                    help="tiktok-login: thời gian chờ đăng nhập tay (giây)")
    return ap


def apply_cli_overrides(config, args):
    return WorkerConfig(
        chunk_sec=args.chunk if args.chunk is not None else config.chunk_sec,
        engine=args.engine if args.engine is not None else config.engine,
        comments_per_chunk=(args.comments_per_chunk
                            if args.comments_per_chunk is not None
                            else config.comments_per_chunk),
        reset_at=getattr(config, "reset_at", 0))


def main(argv=None, opener=None, environ=None, sleep=time.sleep,
         browser_hook=None, transcript_lines=None):
    args = build_parser().parse_args(argv)
    environ = os.environ if environ is None else environ
    if args.mode in ("tiktok-login", "tiktok-check"):
        return run_tiktok_login_mode(args)
    key = environ.get("WORKER_KEY", "")
    if not key:
        print("Thiếu WORKER_KEY trong biến môi trường (lấy từ Vercel env, "
              "không gửi qua chat/CLI).", file=sys.stderr)
        return 2
    if not args.email:
        print("Thiếu --email <email tài khoản trên web>.", file=sys.stderr)
        return 2
    stream = args.stream or ("tiktok" if args.mode.startswith("tiktok") else "fb")
    client = ApiClient(args.api, key, args.email, stream, opener=opener,
                       max_retries=args.max_retries,
                       backoff_base=args.backoff_base,
                       backoff_max=args.backoff_max, sleep=sleep)
    deadline = time.time() + args.minutes * 60 if args.minutes else None

    # Cấu hình: mặc định -> workerConfig (lỗi thì giữ mặc định) -> CLI ghi đè.
    config = apply_cli_overrides(client.fetch_config(WorkerConfig()), args)
    log("Worker mode=%s stream=%s cấu hình=%s" % (args.mode, stream, config))
    try:
        hb = client.heartbeat(status=args.mode)
        if payload_should_stop(hb):
            log("Tool đang tắt — worker không khởi động, chờ bấm Chạy tool.")
            return 0
    except Exception:
        pass

    try:
        if args.mode in ("tiktok-browser", "tiktok-live"):
            hook = browser_hook
            if hook is None and args.browser_hook:
                hook = load_browser_hook(args.browser_hook)
            if hook is None and (args.use_playwright or args.mode == "tiktok-live"):
                hook = (playwright_tiktok_hook(args.playwright_profile)
                        if args.playwright_profile else
                        TikTokBrowserHook(profile_root=args.profile_root,
                                          headless=not args.headed))
            if args.send_real and hook is None:
                log("CẢNH BÁO: --send-real nhưng chưa có hook trình duyệt; "
                    "job sẽ ack failed thay vì giả gửi thật.")
            if not args.send_real:
                log("DRY-RUN: poll job và ack dry_run, không gửi comment thật.")
            transcript_thread = None
            if args.mode == "tiktok-live":
                # Trọn luồng 1 lệnh: thread nghe host STT đẩy transcript,
                # vòng chính poll job + gửi comment qua trình duyệt.
                if not args.url:
                    print("tiktok-live cần --url <link-live-tiktok>.", file=sys.stderr)
                    return 2
                holder = {"config": config}
                source = (stt_pipeline.iter_transcript_lines(transcript_lines)
                          if transcript_lines is not None
                          else transcript_source(args, holder, deadline))
                transcript_thread = threading.Thread(
                    target=run_transcript_mode, daemon=True,
                    name="tiktok-transcript",
                    kwargs=dict(client=client, config=config, source=source,
                                heartbeat_sec=args.heartbeat_sec,
                                config_holder=holder, cli_overrides=args))
                transcript_thread.start()
                log("TikTok live trọn luồng: nghe host + poll/gửi comment%s."
                    % (" THẬT" if args.send_real else " (dry-run)"))
            try:
                stats = run_tiktok_mode(
                    client, send_real=args.send_real, hook=hook,
                    poll_sec=args.poll_sec, heartbeat_sec=args.heartbeat_sec,
                    deadline=deadline, once=args.once, limit=args.poll_limit,
                    sleep=sleep, ack_dry_run=not args.no_ack_dry_run)
            finally:
                if hasattr(hook, "close"):
                    hook.close()
        else:
            holder = {"config": config}
            if transcript_lines is not None:
                source = stt_pipeline.iter_transcript_lines(transcript_lines)
            else:
                source = transcript_source(args, holder, deadline)
            stats = run_transcript_mode(
                client, config, source, heartbeat_sec=args.heartbeat_sec,
                config_holder=holder, cli_overrides=args)
    except KeyboardInterrupt:
        log("Dừng theo yêu cầu (Ctrl+C).")
        return 130
    except (stt_pipeline.PipelineUnavailable,
            stt_pipeline.CaptureError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    log("Kết thúc phiên: %s" % stats)
    return 0


if __name__ == "__main__":
    sys.exit(main())
