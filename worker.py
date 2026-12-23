#!/usr/bin/env python3
"""Worker Auto Comment Livestream — tự chứa trong repo, không gọi file ngoài.

Hai chế độ:

1) transcript (mặc định): tự nghe livestream (yt-dlp + ffmpeg + STT
   faster-whisper/PhoWhisper qua stt_pipeline.py) rồi đẩy transcript lên web.
   Fallback khi thiếu công cụ STT: đọc transcript từ file/stdin.

     WORKER_KEY=... python3 worker.py --email <email> --stream fb --url <link-live>
     WORKER_KEY=... python3 worker.py --email <email> --transcript-file transcript.txt
     cat transcript.txt | WORKER_KEY=... python3 worker.py --email <email> --stdin

2) tiktok-browser: poll job comment TikTok từ web, thực thi qua hook trình
   duyệt, ack kết quả về web. Mặc định DRY-RUN: không gửi thật, ack ghi rõ
   status=dry_run (không giả vờ đã gửi). Gửi thật cần cả --send-real và một
   hook: --browser-hook module:ham hoặc --use-playwright (profile đã đăng
   nhập sẵn, đường dẫn qua --playwright-profile / env TIKTOK_PROFILE_DIR).

     WORKER_KEY=... python3 worker.py --mode tiktok-browser --email <email>
     WORKER_KEY=... python3 worker.py --mode tiktok-browser --email <email> \
         --send-real --use-playwright --playwright-profile <thu-muc-profile>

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
import importlib
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stt_pipeline

DEFAULT_API = "https://auto-comment-livestream.vercel.app"
DEFAULT_CHUNK_SEC = stt_pipeline.DEFAULT_CHUNK_SEC
DEFAULT_ENGINE = stt_pipeline.DEFAULT_ENGINE
DEFAULT_COMMENTS_PER_CHUNK = 1
RETRYABLE_HTTP = {408, 425, 429, 500, 502, 503, 504}


def log(msg):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


class ApiError(RuntimeError):
    def __init__(self, message, status=None, retryable=False):
        super().__init__(message)
        self.status = status
        self.retryable = retryable


class WorkerConfig:
    """Cấu hình worker: mặc định < API workerConfig < CLI ghi đè."""

    def __init__(self, chunk_sec=DEFAULT_CHUNK_SEC, engine=DEFAULT_ENGINE,
                 comments_per_chunk=DEFAULT_COMMENTS_PER_CHUNK):
        self.chunk_sec = stt_pipeline.clamp_chunk(chunk_sec)
        self.engine = stt_pipeline.normalize_engine(engine)
        try:
            self.comments_per_chunk = max(1, min(10, int(comments_per_chunk)))
        except (TypeError, ValueError):
            self.comments_per_chunk = DEFAULT_COMMENTS_PER_CHUNK

    def __repr__(self):
        return ("WorkerConfig(chunk_sec=%r, engine=%r, comments_per_chunk=%r)"
                % (self.chunk_sec, self.engine, self.comments_per_chunk))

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
        return cls(
            chunk_sec=chunk if chunk is not None else base.chunk_sec,
            engine=engine if engine is not None else base.engine,
            comments_per_chunk=(comments if comments is not None
                                else base.comments_per_chunk))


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
                headers={"Content-Type": "application/json"})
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
            except (urllib.error.URLError, OSError, TimeoutError) as exc:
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
                 on_config=None, base_config=None):
        super().__init__(daemon=True, name="worker-heartbeat")
        self.client = client
        self.interval = max(5, int(interval_sec))
        self.status = status
        self.on_config = on_config
        self.base_config = base_config
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run(self):
        while not self._stop_event.wait(self.interval):
            try:
                payload = self.client.heartbeat(status=self.status)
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
    stats = {"pushed": 0, "buffered": 0, "dropped": 0}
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
            text, chunk_id, queued_at = pending[0]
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
                stats["pushed"] += 1
                log("Đã đẩy transcript (%d ký tự) -> %s"
                    % (len(text), client.sanitize(result)[:200]))
            except Exception as exc:
                if len(pending) >= buffer_size:
                    pending.popleft()
                    stats["dropped"] += 1
                    log("Bộ đệm transcript đầy, bỏ bản cũ nhất.")
                pending.append((text, chunk_id, time.time()))
                log("Push transcript lỗi, đã đệm để đẩy lại: %s"
                    % client.sanitize(exc))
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


def playwright_tiktok_hook(profile_dir):
    """Hook Playwright thật: profile trình duyệt đã đăng nhập TikTok sẵn.

    Chỉ được gọi khi --send-real --use-playwright. Không chứa tài khoản/
    mật khẩu; phiên đăng nhập nằm trong profile_dir do người dùng quản lý.
    """
    def hook(job):
        if not profile_dir:
            raise RuntimeError(
                "Thiếu thư mục profile Playwright (--playwright-profile hoặc "
                "env TIKTOK_PROFILE_DIR) đã đăng nhập TikTok.")
        if not job.get("liveUrl"):
            raise RuntimeError("Job không có liveUrl để mở phòng live TikTok.")
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            raise RuntimeError(
                "Thiếu package playwright (xem requirements.txt) và trình "
                "duyệt của nó; hoặc dùng --browser-hook riêng.")
        with sync_playwright() as pw:
            context = pw.chromium.launch_persistent_context(
                profile_dir, headless=False)
            try:
                page = context.pages[0] if context.pages else context.new_page()
                page.goto(job["liveUrl"], wait_until="domcontentloaded",
                          timeout=60000)
                box = page.locator(
                    '[contenteditable="true"], textarea, '
                    'input[placeholder*="comment" i], '
                    'input[placeholder*="bình luận" i]').first
                box.click(timeout=30000)
                box.fill(job["text"])
                page.keyboard.press("Enter")
                page.wait_for_timeout(2000)
            finally:
                context.close()
        return {"ok": True, "status": "sent", "externalId": ""}
    return hook


def execute_job(job, send_real, hook):
    """Thực thi 1 job -> (status, ok, error, external_id). Không giả gửi thật."""
    if not send_real:
        log("DRY-RUN job %s: không gửi thật (%d ký tự)"
            % (job["id"], len(job["text"])))
        return "dry_run", False, "dry-run: chưa gửi thật", ""
    if hook is None:
        return ("failed", False,
                "chưa cấu hình hook trình duyệt (--browser-hook hoặc "
                "--use-playwright), không gửi được", "")
    try:
        result = hook(job)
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
             "failed": 0, "ack_pending": 0}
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
                client.heartbeat(status="tiktok-browser")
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
            if not ok and status != "dry_run":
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


# --- CLI -----------------------------------------------------------------------

def build_parser():
    ap = argparse.ArgumentParser(
        description="Worker Auto Comment Livestream (transcript / tiktok-browser)")
    ap.add_argument("--mode", choices=["transcript", "tiktok-browser"],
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
                    help="ghi đè số comment/chunk (mặc định từ workerConfig)")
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
    return ap


def apply_cli_overrides(config, args):
    return WorkerConfig(
        chunk_sec=args.chunk if args.chunk is not None else config.chunk_sec,
        engine=args.engine if args.engine is not None else config.engine,
        comments_per_chunk=(args.comments_per_chunk
                            if args.comments_per_chunk is not None
                            else config.comments_per_chunk))


def main(argv=None, opener=None, environ=None, sleep=time.sleep,
         browser_hook=None, transcript_lines=None):
    args = build_parser().parse_args(argv)
    environ = os.environ if environ is None else environ
    key = environ.get("WORKER_KEY", "")
    if not key:
        print("Thiếu WORKER_KEY trong biến môi trường (lấy từ Vercel env, "
              "không gửi qua chat/CLI).", file=sys.stderr)
        return 2
    if not args.email:
        print("Thiếu --email <email tài khoản trên web>.", file=sys.stderr)
        return 2
    stream = args.stream or ("tiktok" if args.mode == "tiktok-browser" else "fb")
    client = ApiClient(args.api, key, args.email, stream, opener=opener,
                       max_retries=args.max_retries,
                       backoff_base=args.backoff_base,
                       backoff_max=args.backoff_max, sleep=sleep)
    deadline = time.time() + args.minutes * 60 if args.minutes else None

    # Cấu hình: mặc định -> workerConfig (lỗi thì giữ mặc định) -> CLI ghi đè.
    config = apply_cli_overrides(client.fetch_config(WorkerConfig()), args)
    log("Worker mode=%s stream=%s cấu hình=%s" % (args.mode, stream, config))
    try:
        client.heartbeat(status=args.mode)
    except Exception:
        pass

    try:
        if args.mode == "tiktok-browser":
            hook = browser_hook
            if hook is None and args.browser_hook:
                hook = load_browser_hook(args.browser_hook)
            if hook is None and args.use_playwright:
                hook = playwright_tiktok_hook(args.playwright_profile)
            if args.send_real and hook is None:
                log("CẢNH BÁO: --send-real nhưng chưa có hook trình duyệt; "
                    "job sẽ ack failed thay vì giả gửi thật.")
            if not args.send_real:
                log("DRY-RUN: poll job và ack dry_run, không gửi comment thật.")
            stats = run_tiktok_mode(
                client, send_real=args.send_real, hook=hook,
                poll_sec=args.poll_sec, heartbeat_sec=args.heartbeat_sec,
                deadline=deadline, once=args.once, limit=args.poll_limit,
                sleep=sleep, ack_dry_run=not args.no_ack_dry_run)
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
