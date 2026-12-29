#!/usr/bin/env python3
"""Watcher: phiên live FB đang chạy mà worker nghe host chưa chạy -> tự khởi động.

Chạy --once (hook Muse gọi mỗi 30s) hoặc --loop (daemon dự phòng).
- Đọc trạng thái bằng action workerPeek (chỉ đọc, không giả heartbeat).
- Chống chạy trùng: flock + kiểm tra tiến trình worker.py theo email/url.
- Cooldown 120s/lần khởi động, tối đa 5 lần/giờ cho cùng url rồi nghỉ 30 phút.
- WORKER_KEY đọc từ .env.worker.local, không bao giờ ghi ra log.
"""
import fcntl, json, os, signal, subprocess, sys, time, urllib.request

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
API = "https://auto-comment-livestream.vercel.app/api/app"
PYTHON = os.path.expanduser("~/workspace/.venv-yt/bin/python")
ACCOUNTS = os.environ.get(
    "AUTO_CMT_ACCOUNTS",
    "h23102004@gmail.com,hoaianhnguyenthi2310@gmail.com").split(",")
STATE = "/tmp/auto-cmt-watcher-state.json"
LOG = "/tmp/auto-cmt-watcher.log"
WORKER_LOG = "/tmp/auto-cmt-worker-auto.log"

def log(msg):
    line = "[%s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line, flush=True, file=sys.stderr)
    try:
        with open(LOG, "a") as f: f.write(line + "\n")
    except OSError: pass

def worker_key():
    with open(os.path.join(BASE, ".env.worker.local")) as f:
        for row in f:
            if row.startswith("WORKER_KEY="):
                return row.strip().split("=", 1)[1].strip('"\'')
    raise RuntimeError("thiếu WORKER_KEY trong .env.worker.local")

def peek(key, email):
    body = json.dumps({"action": "workerPeek", "key": key,
                       "email": email, "stream": "fb"}).encode()
    req = urllib.request.Request(API, data=body,
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode())

def local_workers():
    """[(pid, email, url)] của tiến trình worker.py đang chạy."""
    out = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit(): continue
        try:
            with open("/proc/%s/cmdline" % pid, "rb") as f:
                parts = [p.decode(errors="ignore") for p in f.read().split(b"\0") if p]
        except OSError: continue
        if not any(p.endswith("worker.py") for p in parts): continue
        def arg(name):
            return parts[parts.index(name) + 1] if name in parts and parts.index(name) + 1 < len(parts) else ""
        out.append((int(pid), arg("--email"), arg("--url")))
    return out

def load_state():
    try:
        with open(STATE) as f: return json.load(f)
    except (OSError, ValueError): return {}

def save_state(st):
    with open(STATE, "w") as f: json.dump(st, f)

def start_worker(key, email, url):
    env = dict(os.environ, WORKER_KEY=key, YTDLP_NO_CHECK_CERT="1")
    with open(WORKER_LOG, "ab") as lf:
        p = subprocess.Popen(
            [PYTHON, "worker.py", "--email", email, "--stream", "fb", "--url", url],
            cwd=BASE, env=env, stdout=lf, stderr=lf, start_new_session=True)
    log("ĐÃ KHỞI ĐỘNG worker pid=%d email=%s url=%s" % (p.pid, email, url))
    return p.pid

def check_once():
    key = worker_key()
    state, workers, now = load_state(), local_workers(), time.time()
    acted = []
    for email in ACCOUNTS:
        email = email.strip()
        try:
            info = peek(key, email)
        except Exception as e:
            log("peek lỗi %s: %s" % (email, e)); continue
        if info.get("runState") != "running" or not info.get("liveUrl"):
            continue
        url = info["liveUrl"]
        age = (info.get("serverNow", 0) - info.get("workerLastSeenAt", 0)) / 1000.0
        mine = [(pid, u) for pid, e, u in workers if e == email]
        same = [pid for pid, u in mine if u == url]
        if same and age <= 180:
            continue  # worker đang chạy đúng phiên, heartbeat còn mới
        # cooldown / chống vòng lặp khởi động
        rec = state.get(email, {})
        starts = [t for t in rec.get("starts", []) if now - t < 3600]
        if starts and now - starts[-1] < 120:
            log("chờ cooldown %s (heartbeat cũ %.0fs)" % (email, age)); continue
        if len(starts) >= 5 and now - starts[-1] < 1800:
            log("nghỉ chống lặp %s: đã khởi động %d lần/giờ" % (email, len(starts))); continue
        for pid, u in mine:  # worker phiên cũ / treo heartbeat
            try:
                os.kill(pid, signal.SIGTERM)
                log("dừng worker cũ pid=%d url=%s (phiên hiện tại %s, heartbeat cũ %.0fs)"
                    % (pid, u, url, age))
            except OSError: pass
        pid = start_worker(key, email, url)
        starts.append(now)
        state[email] = {"starts": starts, "url": url, "pid": pid}
        acted.append({"email": email, "url": url, "pid": pid,
                      "heartbeat_age_sec": round(age)})
    save_state(state)
    return acted

def main():
    lock = open("/tmp/auto-cmt-watcher.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print(json.dumps({"acted": [], "skipped": "watcher khác đang chạy"})); return 0
    if "--loop" in sys.argv:
        log("watcher daemon bắt đầu, kiểm tra mỗi 30s")
        while True:
            try: check_once()
            except Exception as e: log("watcher lỗi: %s" % e)
            time.sleep(30)
    acted = check_once()
    print(json.dumps({"acted": acted}, ensure_ascii=False))
    return 0

if __name__ == "__main__":
    sys.exit(main())
