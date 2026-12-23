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
- Test: `npm test` (backend), `npm run test:py` (worker), `npm run test:all`

## Giới hạn đã biết
- State 1 JSON trên Vercel Blob: mutex trong 1 instance + ghi có điều kiện theo
  ETag (`ifMatch`) giữa các instance + claim lưu trước khi gửi. Xung đột ETag ở
  action an toàn phát lại (cài đặt/kho/Page/worker transcript-poll-ack...) được
  server tự load state mới và chạy lại tối đa 4 lần; worker cũng tự retry khi
  nhận 409 có cờ `retryable`. Action dispatch trực tiếp không phát lại (tránh
  phá giãn cách/nhân đôi) nên xung đột ở đó vẫn trả 409 retryable, nhịp
  poll/heartbeat kế tiếp quét tiếp. Dừng khẩn cấp tự load/ghi lại ngoài mutex
  và huỷ toàn bộ pending. Vẫn chưa triệt để như DB transaction: một comment đã
  claim và đang gọi Graph trước thời điểm dừng không thu hồi được. Muốn dứt
  điểm cần chuyển state sang database.
- Cron Vercel Hobby 1 lần/ngày chỉ còn vai trò quét dọn hằng ngày. Khi live,
  nhịp gửi do 3 nguồn kích hoạt: web mở (poll 5 giây), worker transcript mỗi
  chunk, và worker heartbeat mỗi 30 giây (backend quét dispatch FB ngay trong
  heartbeat nên host im lặng/web đóng vẫn gửi comment tới giờ, miễn worker
  còn chạy). Không mở web và không chạy worker thì comment tới giờ nằm chờ,
  quá hạn >5 phút bị bỏ để không gửi dồn. Muốn tự gửi 24/7 không worker cần
  cron ngoài gọi `cronDispatch` bằng CRON_SECRET hoặc nâng gói Vercel.
- TikTok chưa gửi thật mặc định (dry-run), gửi thật qua worker trình duyệt.

- Comment `cancelled`/`dry_run`/`needs_review` là trạng thái kết thúc, không gửi lại;
  Graph timeout sau POST chuyển `needs_review` để kiểm tra tay, không tự retry gây trùng.
  Worker transcript có `chunkId` chống trùng khi retry mất phản hồi; transcript đệm quá 5 phút bị bỏ.
