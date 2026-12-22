# Auto Comment Livestream

Công cụ web quản lý và tự động sinh bình luận (comment) cho phiên livestream, hỗ trợ lưu trữ trạng thái bền vững trên Vercel Blob và kết nối transcript giọng nói (STT) từ worker chạy local.

## Cơ chế hoạt động (5 bước)

1. **Thiết lập phiên live:** Nhập link livestream, cấu hình Page token `EAA` (đối với Facebook), thêm kho comment cố định và chọn tỉ lệ trộn giữa kho cố định với bình luận sinh theo lời host.
2. **Tự nghe host (STT):** `worker.py` thu audio livestream theo từng đoạn và chuyển giọng nói thành văn bản (transcript), sau đó đẩy lên endpoint `/api/app`. (Ngoài ra vẫn có thể dán transcript thủ công trên giao diện web.)
3. **Sinh comment nhất quán:** Hệ thống trộn câu từ kho cố định (chưa dùng) và câu sinh theo ngữ cảnh lời host/persona; áp dụng quy tắc teencode sao cho **một comment chỉ dùng một kiểu nhất quán**, mặc định viết thường chữ cái đầu (tùy chọn) và thêm dấu chấm `.` cuối câu.
4. **Hàng đợi luân phiên & chống trùng:** Bình luận mới được đưa vào hàng đợi, luân phiên qua các Page/tài khoản đang bật, giãn cách ngẫu nhiên mặc định **45–90 giây** (có giới hạn số comment/giờ) và kiểm tra trạng thái để tránh gửi trùng.
5. **Gửi `EAA` & ghi log:** Khi ở chế độ gửi thật (`eaa_live`) trên Facebook, hệ thống gửi comment qua Graph API bằng Page token `EAA`, lưu `externalId` (nếu thành công) hoặc thông báo lỗi và ghi toàn bộ lịch sử vào log (tối đa 200 mục gần nhất).

## Hai luồng nền tảng

- **Facebook (`fb`):** Hỗ trợ hai chế độ — chạy thử (`dry_run`) và gửi thật (`eaa_live`) thông qua Facebook Graph API bằng Page token `EAA`.
- **TikTok (`tiktok`):** Hiện hoạt động ở chế độ **dry-run** trên web (giữ hàng đợi chờ worker trình duyệt nếu bật chế độ gửi thật).

## Cấu trúc thư mục

```text
.
├── api/
│   └── app.js          # Vercel Serverless Function (API + Vercel Blob)
├── index.html          # Giao diện web quản trị
├── worker.py           # Cầu nối đẩy transcript STT từ local lên API web
├── package.json        # Khai báo dependency (@vercel/blob)
├── vercel.json         # Cấu hình timeout serverless & cache header
├── .env.example        # Mẫu tên biến môi trường (không chứa giá trị thật)
├── .gitignore          # Loại trừ .env, node_modules, .vercel, __pycache__
└── README.md           # Tài liệu hướng dẫn
```

## Biến môi trường cần đặt trên Vercel

Chỉ khai báo **tên biến** và điền giá trị trực tiếp trong phần **Settings → Environment Variables** trên Vercel (xem mẫu trong `.env.example`):

- `ADMIN_EMAIL`
- `USER2_EMAIL`
- `AUTH_SECRET`
- `WORKER_KEY`
- `BLOB_READ_WRITE_TOKEN` (tự động cấp khi kết nối Vercel Blob Store)

## Cách deploy lên Vercel

1. Đẩy mã nguồn lên repository GitHub.
2. Đăng nhập [Vercel](https://vercel.com), chọn **Add New… → Project** và import repository.
3. Tạo/kết nối **Vercel Blob Store** trong mục Storage để Vercel tự gắn `BLOB_READ_WRITE_TOKEN`.
4. Thêm đầy đủ các biến môi trường nêu trên trong **Settings → Environment Variables**.
5. Nhấn **Deploy**. Khi mở web lần đầu, đăng nhập bằng email đã khai báo trong `ADMIN_EMAIL` hoặc `USER2_EMAIL` để tự đặt mật khẩu (tối thiểu 6 ký tự).

## Cách chạy `worker.py`

`worker.py` là cầu nối đọc stdout dạng `TRANSCRIPT:...` từ pipeline STT local (`~/workspace/live-comment-tool/run_auto.py`) và gửi lên API web:

```bash
WORKER_KEY=<gia-tri-WORKER_KEY> python3 worker.py \
  --api https://<ten-domain-vercel-cua-ban> \
  --email <email-tai-khoan> \
  --stream fb \
  --url "<link-livestream>" \
  --minutes 240
```

Trong đó `--stream` nhận `fb` hoặc `tiktok`.

## Lưu ý bảo mật

- **Không bao giờ** commit file `.env`, Page token `EAA`, `AUTH_SECRET`, `WORKER_KEY`, `BLOB_READ_WRITE_TOKEN`, mật khẩu hoặc cookie lên GitHub.
- Luôn kiểm tra `git status` trước khi push; chỉ commit `.env.example` với giá trị rỗng.
- Không chia sẻ `WORKER_KEY` hoặc token qua chat hay ảnh chụp màn hình.
- Giao diện web chỉ trả về 4 ký tự cuối của token (`tokenLast4`) để kiểm tra, không hiển thị lại token đầy đủ.

## Vá lỗi audit (22/12/2026)
- Auto gửi: dispatchDue quét queue cũ + cron Vercel (gói Hobby: cron ngày; khi đang chạy, worker transcript và web poll 5 giây cũng quét comment tới giờ).
- Giãn cách cộng dồn không dồn lịch; teencode ranh giới từ Unicode, 1 kiểu/comment, dấu chấm cuối câu.
- Claim dispatching lưu trước khi gọi Graph, retry tối đa 3 lần backoff rồi failed, prune queue/transcript/log, tỉ lệ kho/host theo cửa sổ phiên.
- Bảo mật: token mã hoá AES-256-GCM, mật khẩu scrypt+salt, session có hạn/thu hồi, rate-limit đăng nhập.
- Persona + cấu hình worker dùng thật; sinh comment đa dạng, chống trùng gần đây.
- TikTok: workerPoll/workerAck cho worker trình duyệt (mặc định dry-run, không giả gửi thật).
- Worker tự chứa trong repo (worker.py + stt_pipeline.py), retry/backoff, heartbeat.
- Test: `node --test tests/backend.test.mjs` và `python3 tests/worker_test.py`.
- Env bổ sung: CRON_SECRET, TOKEN_ENC_KEY (tùy chọn, mặc định suy từ AUTH_SECRET).
