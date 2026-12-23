# Auto Comment Livestream

Tool nghe host livestream (worker STT local) và sinh comment theo host trộn kho
comment cố định, gửi bằng token EAA từng Page (Facebook) / worker trình duyệt
(TikTok, mặc định dry-run).

## Cấu trúc
- `index.html` — giao diện web (Tổng quan / Chạy tool / Auto cmt fb / Auto cmt tiktok, workflow 5 bước)
- `api/app.js` — backend Vercel: auth, kho, hàng đợi giãn 45–90s chống burst/trùng, dispatch EAA, worker endpoints
- `worker.py` — worker local: đẩy transcript, poll/ack job TikTok, heartbeat/config
- `stt_pipeline.py` — thu audio (yt-dlp native downloader, giới hạn đoạn tải) + STT faster-whisper/PhoWhisper
- `tests/` — backend.test.mjs, worker_test.py
- `requirements.txt`, `vercel.json`, `package.json`

## Biến môi trường (Vercel)
Xem `.env.example`: ADMIN_EMAIL, USER2_EMAIL, AUTH_SECRET, TOKEN_KEY,
SETUP_CODE, WORKER_KEY, CRON_SECRET, BLOB_READ_WRITE_TOKEN.
Thiếu AUTH_SECRET/TOKEN_KEY server trả 503; đặt mật khẩu lần đầu cần SETUP_CODE.

## Chạy
- Web: deploy Vercel, mở https://auto-comment-livestream.vercel.app
- Worker nghe host: `WORKER_KEY=... python3 worker.py --email <email> --url <link live>`
  (cần yt-dlp + ffmpeg + faster-whisper; `YTDLP_NO_CHECK_CERT=1` chỉ khi máy sau proxy MITM)
- Test: `node --test tests/backend.test.mjs` và `python3 tests/worker_test.py`

## Giới hạn đã biết
- State 1 JSON trên Vercel Blob: mutex trong 1 instance + claim lưu trước khi gửi
  giảm thiểu race/trùng, chưa triệt để như DB transaction.
- Cron Vercel Hobby 1 lần/ngày: khi live cần mở web hoặc chạy worker để quét comment tới giờ.
- TikTok chưa gửi thật mặc định (dry-run), gửi thật qua worker trình duyệt.
