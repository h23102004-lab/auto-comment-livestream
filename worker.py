#!/usr/bin/env python3
"""Worker auto nghe host -> đẩy transcript lên web Auto Comment Livestream.
Chạy 3-4 tiếng/ngày free trên máy Muse:
  WORKER_KEY=... python3 worker.py --email <email-tai-khoan> --stream fb --url <link-live>
Tái dùng pipeline thu audio/STT ở ~/workspace/live-comment-tool/run_auto.py:
worker này chỉ là cầu nối transcript -> API web (kho/tỉ lệ/hàng đợi/log lưu bền trên web).
"""
import argparse, json, os, subprocess, sys, urllib.request

def push(api, key, email, stream, text):
    data = json.dumps({"action": "workerTranscript", "key": key, "email": email,
                       "stream": stream, "text": text}).encode()
    req = urllib.request.Request(api.rstrip("/") + "/api/app", data=data,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="https://auto-comment-livestream.vercel.app")
    ap.add_argument("--email", required=True)
    ap.add_argument("--stream", choices=["fb", "tiktok"], default="fb")
    ap.add_argument("--url", required=True, help="link livestream")
    ap.add_argument("--minutes", type=int, default=240)
    a = ap.parse_args()
    key = os.environ.get("WORKER_KEY", "")
    if not key:
        sys.exit("Thiếu WORKER_KEY (lấy từ Vercel env, không gửi qua chat)")
    # Gọi worker STT local, đọc transcript từng đoạn rồi đẩy lên web.
    loops = max(1, a.minutes * 60 // 20)
    cmd = [sys.executable, os.path.expanduser("~/workspace/live-comment-tool/run_auto.py"),
           a.url, "--chunk", "20", "--loops", str(loops)]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
    for line in proc.stdout:
        line = line.strip()
        if line.startswith("TRANSCRIPT:"):
            text = line[len("TRANSCRIPT:"):].strip()
            if text:
                print(push(a.api, key, a.email, a.stream, text), flush=True)
    proc.wait()
