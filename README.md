# Auto Comment Livestream

Tool nghe host livestream (worker STT local) và sinh comment theo host trộn kho
comment cố định, gửi bằng token EAA từng Page (Facebook) / worker trình duyệt
(TikTok qua worker trình duyệt, profile đăng nhập sẵn từng tài khoản).

## Cấu trúc
- `index.html` — giao diện web (Tổng quan / Chạy tool / Auto cmt fb / Auto cmt tiktok, workflow 5 bước)
- `api/app.js` — backend Vercel: auth, kho, hàng đợi giãn 45–90s chống burst/trùng, dispatch EAA, worker endpoints
- `api/db.js` — Postgres (Neon): schema tách bảng accounts/streams/pages/bank/queue/transcripts/logs/rules, transaction theo version từng row
- `worker.py` — worker local: đẩy transcript, poll/ack job TikTok, heartbeat/config
- `stt_pipeline.py` — transcript ưu tiên CC/caption track Facebook (wvtt trong DASH manifest), STT faster-whisper/PhoWhisper làm dự phòng khi live không có CC
- `tests/` — backend.test.mjs, worker_test.py
- `requirements.txt`, `vercel.json`, `package.json`

## Biến môi trường (Vercel)
Xem `.env.example`: ADMIN_EMAIL, ADMIN_EMAILS (admin bổ sung, phân tách dấu phẩy), USER2_EMAIL, AUTH_SECRET, TOKEN_KEY,
SETUP_CODE, WORKER_KEY, CRON_SECRET, DATABASE_URL, BLOB_READ_WRITE_TOKEN, GEMINI_API_KEY, RESEND_API_KEY, ADMIN_OTP_FROM
(tuỳ chọn), GEMINI_MODEL (mặc định gemini-3.5-flash-lite).
Thiếu AUTH_SECRET/TOKEN_KEY server trả 503; đặt mật khẩu lần đầu cần SETUP_CODE.

## Chạy
- Web: deploy Vercel, mở https://auto-comment-livestream.vercel.app
- Worker nghe host: `WORKER_KEY=... python3 worker.py --email <email> --url <link live>`
  (cần yt-dlp + ffmpeg + faster-whisper; `YTDLP_NO_CHECK_CERT=1` chỉ khi máy sau proxy MITM)
- TikTok đăng nhập từng tài khoản (dùng đúng username đích trên web):
  `python3 worker.py --mode tiktok-login --account <tên>` rồi kiểm tra
  `python3 worker.py --mode tiktok-check --account <tên>`
- TikTok chạy trọn luồng (nghe host + gửi thật), web chọn chế độ Gửi thật:
  `WORKER_KEY=... python3 worker.py --mode tiktok-live --email <email> --url <link-live-tiktok> --send-real`
  (cần playwright + chromium; máy sau proxy có auth thì đặt
  `TIKTOK_BROWSER_PROXY=http://127.0.0.1:8899` trỏ proxy local không auth)
- Test: `npm test` (backend), `npm run test:py` (worker), `npm run test:all`
- Mỗi transcript có nội dung sinh 1–2 comment: ngắn/ít ý sinh 1, dài/nhiều ý
  sinh 2; transcript rỗng/thưa/`[SKIP]` sinh 0. Trần cấu hình
  `autoCommentsPerChunk`/`commentsPerTranscript` chỉ 1 hoặc 2. Transcript chỉ
  là CTA vận hành live (inbox/comment/thả tim/chia sẻ/còn thắc mắc/cần hỗ trợ
  thêm/nhanh tay đăng ký) mà không có dịch vụ/sản phẩm/giá/ưu đãi/ý cụ thể
  trong transcript hoặc ngữ cảnh gần đây thì SKIP, kể cả khi tỉ lệ kho cao;
  nếu ngữ cảnh gần đây có dịch vụ cụ thể thì sinh 1 comment hỏi đúng dịch vụ
  đó, không lặp lại CTA.
- Gemini AI là bộ sinh comment theo host chính khi có key: dán key vào
  **Chạy tool → ⚙ Cấu hình chung → Gemini AI sinh comment theo host → Gemini API key**
  (ô mật khẩu, lưu mã hoá phía server, UI chỉ hiện trạng thái + đuôi che)
  hoặc đặt `GEMINI_API_KEY` trong env. Model mặc định `gemini-3.5-flash-lite`,
  sửa được trong cùng màn Cấu hình. Model cũ `gemini-2.5-flash` đã bị Google đóng với project/key mới (404) nên tự chuyển sang Flash Lite; nếu model cấu hình vẫn 404, server gọi ListModels, chọn Flash generateContent khả dụng và lưu lại. Nút **Test Gemini thật (không gửi live)** kiểm chứng key/model bằng transcript mẫu, không đưa comment vào hàng chờ. Prompt gồm transcript mới nhất, ngữ cảnh
  gần đây, comment gần đây chống trùng và persona Page; output JSON được
  validate 1–2 câu, bám thực thể/ý, persona sai/thiếu dấu viết thường toàn bộ kể cả tên dịch vụ/thương hiệu, không generic/thuật ngữ hoá học/bịa giá
  hay cam kết, lỗi output sửa tối đa 1 lần. Persona hiểu biết thấp về
  dịch vụ/sản phẩm/quy trình/giá/điều kiện áp dụng, không hỏi tào lao thao tác
  ai cũng biết như “inbox hỗ trợ là sao”. Phong cách ngắn tự nhiên như khách
  thật gõ nhanh, thường không dùng teencode quá nhiều vì nhìn giả: mỗi comment
  chỉ khoảng 1–3 viết tắt/teencode nhẹ, phần còn lại gần đúng chính tả, không
  bỏ dấu toàn câu theo mặc định. Viết tắt đời thường được chọn đúng ngữ cảnh
  gồm cj/c, e, a, mk/m, k/ko/kh, vs, đc/dc, r, z/v, nhiu, bnhieu/bn, ib, tv,
  dv, km, hs, sv, trc, h, hnay, lun, thui, ak và hạt nha/nè/á/ơi. Mỗi Page một
  giọng xưng hô/kiểu gõ cố định (`personaVoice`/`personaTypingStyle`, tự gán ổn
  định theo Page nếu chưa cấu hình): Page gần đúng chính tả có ạ, Page tắt nhẹ,
  Page tắt vừa chỉ thỉnh thoảng tắt hơn. Không lặp cấu trúc/mẫu câu, mở bằng
  tình trạng cá nhân + một nỗi lo/mong muốn khi phù hợp, hỏi đúng một ý vòng
  đời dịch vụ, chen comment trải nghiệm xen kẽ câu hỏi, không mỉa mai/khen
  rỗng. Validator chặn CTA vô nghĩa, khen rỗng/mỉa mai, cam kết chắc chắn,
  teencode quá dày/khó đọc, trùng/gần trùng ý và trùng cấu trúc gần đây. Chưa có key/Gemini lỗi/timeout/
  hết quota thì fallback trích ý cụ thể (`fallback-host`), không bám được ý
  thì SKIP; phần kho theo tỉ lệ vẫn lấy kho đã nạp (`bank`), phần AI log
  `ai-host`.

## Giới hạn đã biết
- State chính nằm trên Postgres Neon, tách bảng accounts, streams, pages,
  bank_comments, queue_items, transcripts, logs, rules, sessions/login attempts.
  Mỗi lần ghi là một transaction `apply_state_diff`: update/delete bắt đúng
  version của row, claim queue còn bắt trạng thái `pending`, nên hai writer sửa
  hai row khác nhau không đè nhau và hai writer claim cùng comment chỉ một thắng.
  Lần đầu có `DATABASE_URL`, server tự backup state Blob sang
  `backups/state-auto-cmt-before-postgres-*.json` rồi migration một lần sang
  Postgres; Blob gốc giữ nguyên để rollback bằng `STATE_STORE=blob` (lưu ý:
  rollback sau khi đã ghi dữ liệu mới trên Postgres sẽ quay về snapshot Blob cũ).
  Một comment đã claim và đang gọi Graph trước thời điểm dừng vẫn không thu hồi được.
- Cron Vercel Hobby 1 lần/ngày chỉ còn vai trò quét dọn hằng ngày. Khi live,
  nhịp gửi do 3 nguồn kích hoạt: web mở (poll 5 giây), worker transcript mỗi
  chunk, và worker heartbeat mỗi 30 giây (backend quét dispatch FB ngay trong
  heartbeat nên host im lặng/web đóng vẫn gửi comment tới giờ, miễn worker
  còn chạy). Không mở web và không chạy worker thì comment tới giờ nằm chờ,
  quá hạn >5 phút bị bỏ để không gửi dồn. Muốn tự gửi 24/7 không worker cần
  cron ngoài gọi `cronDispatch` bằng CRON_SECRET hoặc nâng gói Vercel.
- TikTok gửi thật qua worker trình duyệt (TikTok không có API đăng bình luận
  live thay người xem): mỗi tài khoản 1 profile trong `tiktok-profiles/<tên>/`
  (không commit), người dùng tự đăng nhập trong profile, worker không giữ
  mật khẩu. Web dry-run thì worker không gửi thật dù có `--send-real`;
  đã bấm gửi mà không kiểm chứng được thì `needs_review`, không tự gửi lại.

- Comment `cancelled`/`dry_run`/`needs_review` là trạng thái kết thúc, không gửi lại;
  Graph timeout sau POST chuyển `needs_review` để kiểm tra tay, không tự retry gây trùng.
  Worker transcript có `chunkId` chống trùng khi retry mất phản hồi; transcript đệm quá 5 phút bị bỏ.

## Quy mô ~80 Page
- Nạp hàng loạt ở Bước 1.2b (mỗi dòng `Graph ID | token`, tối đa 100 dòng/lượt,
  trần 200 Page): trùng Graph ID tự bỏ qua, lỗi từng dòng báo riêng, lô còn lại vẫn nạp.
  Token System User quản lý >100 Page được phân trang `/me/accounts` để tìm đúng Page.
- Phân bổ Page theo LRU (Page lâu chưa được gán nhất đi trước) nên 80 Page chia đều;
  thêm/tắt/xoá Page giữa chừng không lệch vòng. Bật/tắt/xoá hàng loạt và kho hàng loạt
  là 1 request (không còn vòng lặp từng dòng ghi đè state).
- Page token hết hạn/bị thu hồi (Graph 190/102/463/467) tự bị tắt + comment trả hàng
  chờ gán Page khác, không đốt lượt thử. Page bị Graph rate-limit (4/17/32/613/80004)
  nghỉ cooldown 15 phút, comment gán lại Page khác.
- Chống backlog: sinh comment (1/chunk 15–30s) nhanh hơn gửi (giãn 45–90s) nên tool
  dừng sinh khi hàng chờ ≥120 pending hoặc đã hẹn xa hơn 12 phút — tránh comment gửi
  sau hàng giờ lạc chủ đề host. Muốn chạy dày hơn ở 80 Page thì giảm giãn cách và
  tăng giới hạn/giờ tương ứng (mặc định 30/giờ là trần toàn live, không phải mỗi Page);
  giãn dưới ~15s cần mở web (poll 5s), worker heartbeat 30s một mình không đủ nhịp.
- Cửa sổ chống trùng câu tự mở rộng theo số Page (tối đa 240 câu gần nhất).
- Postgres đã tách row theo Page/kho/queue/transcript/log nên 80 Page và nhiều
  writer không còn ghi đè một JSON chung. Nếu chạy nhiều live song song, vẫn nên
  tách phiên live thành bảng riêng để lịch sử/queue theo từng live rõ hơn.

## Hai tài khoản cùng một live Facebook
- Khi hai tài khoản tool cùng chạy một `liveObjectId` và nạp pool Page giống
  nhau, backend điều phối theo Graph Page ID: mỗi tài khoản giữ lease một Page
  đích khác nhau trên live đó (lease 10 phút, worker heartbeat gia hạn khi còn
  pending; dừng/tạm dừng/đổi live/token chết/rate-limit thì nhả, hết hạn tự nhả).
  Transcript dài sinh 2 comment vẫn bám Page đích của tài khoản đó để không
  chiếm hết pool. Claim vào Page đang do tài khoản kia giữ sẽ gán lại Page khác,
  hết Page thì hoãn thay vì gửi trùng.
- Nội dung chống trùng giữa các tài khoản cùng live theo text đã bỏ dấu/câu
  trong cửa sổ 30 phút. Cùng transcript từ hai worker được phép sinh cho mỗi
  tài khoản một lần, nhưng chính tài khoản đó lặp lại trong 90 giây thì SKIP.
- Rate toàn cục theo live không nhân đôi: giãn cách toàn cục là `spacingMin`
  lớn nhất của các tài khoản đang chạy cùng live; trần giờ toàn cục là
  `hourlyLimit` lớn nhất của nhóm, đồng thời vẫn giữ giới hạn riêng từng tài
  khoản. Màn Chạy tool và `workerConfig` hiện số tài khoản cùng live, giãn/trần
  toàn cục và Page nào đang do Tài khoản A/B giữ (không hiện email/token/key).
- Bản ghi điều phối nằm ở `app_meta.key='coordination'` trên Postgres (top-level
  `coordination` khi rollback Blob). Mỗi lần sinh/claim đều cập nhật bản ghi
  chung trong cùng transaction version-checked, nên hai instance đồng thời chỉ
  một ghi thắng; lượt thua nhận conflict và worker/action replay-safe chạy lại
  trên state mới. Giới hạn còn lại: nếu một tài khoản đã chiếm mọi Page trước
  khi tài khoản kia bắt đầu, tài khoản mới phải chờ lease hết hạn/Page được
  nhả; comment đã claim và đang gọi Graph không thu hồi được.

## Hai tài khoản cùng một live TikTok
- Khi hai tài khoản tool cùng chạy một live TikTok và nạp pool tài khoản
  TikTok giống nhau, backend điều phối theo **username đích** (lấy từ link
  profile `https://www.tiktok.com/@username`, `@username` hoặc username nhập
  ở tên tài khoản; tên hiển thị khác nhau vẫn nhận diện cùng đích nếu cùng
  username). Mỗi tài khoản tool giữ lease một username khác nhau trên live đó
  (lease 10 phút, worker heartbeat gia hạn khi còn chạy; dừng/tạm dừng/đổi
  live/tắt/xoá tài khoản đích/profile hết đăng nhập/worker lỗi terminal thì
  nhả, hết hạn tự nhả). Transcript dài sinh 2 comment vẫn bám username đích
  của tài khoản tool đó. `workerPoll` claim vào username đang do tài khoản
  tool kia giữ sẽ gán lại username khác, hết đích thì hoãn thay vì gửi trùng.
- Khóa live TikTok được chuẩn hoá không cần resolve mạng: URL có
  `room_id`/`live_id` hoặc Room ID nhập tay dùng khóa room; link chuẩn
  `/@host/live` bỏ query/share params và dùng khóa theo host; link rút gọn
  `vt.tiktok.com/<mã>`, `vm.tiktok.com/<mã>` hoặc `tiktok.com/t/<mã>` bỏ
  query và dùng khóa theo mã share. Giới hạn còn lại: hai mã share khác nhau
  cùng trỏ một live, hoặc một bên dùng link `/@host/live` còn bên kia dùng mã
  share/Room ID, sẽ không tự nhận là cùng live nếu không resolve; khi chạy hai
  tài khoản nên nhập cùng dạng link chuẩn `/@host/live` hoặc cùng Room ID.
  Khóa `/@host/live` là khóa phòng của host, lease/chống trùng chỉ giữ trong
  cửa sổ ngắn của phiên chạy.
- Nội dung chống trùng giữa các tài khoản cùng live theo text đã bỏ dấu/câu
  trong cửa sổ 30 phút. Cùng transcript từ hai worker được phép sinh cho mỗi
  tài khoản tool một lần, nhưng chính tài khoản đó lặp lại trong 90 giây thì
  SKIP. Rate toàn cục theo live không nhân đôi: giãn cách toàn cục là
  `spacingMin` lớn nhất của các tài khoản đang chạy cùng live; trần giờ toàn
  cục là `hourlyLimit` lớn nhất của nhóm, đồng thời vẫn giữ giới hạn riêng.
- `workerPoll` là điểm claim gửi thật: backend kiểm tra lease username, trùng
  nội dung, giãn/trần toàn cục ngay tại claim, chỉ phát tối đa 1 job/lượt và
  giữ `claimId`/`idempotencyKey` cho `workerAck`. Web dry-run vẫn trả
  `dryRun=true` để worker tuyệt đối không gửi thật dù có `--send-real`.
  `needs_review` là terminal, không tự retry. Profile chưa đăng nhập/phiên hết
  hạn được ack lỗi sẽ tắt tài khoản đích đó, nhả lease, không đốt attempts của
  comment và trả job chờ gán username khác. Worker mở profile theo username
  đích trong job, vì vậy đăng nhập profile bằng đúng username
  (`--mode tiktok-login --account <username>`).
- Màn Chạy tool, bảng tài khoản TikTok, log và `workerConfig` hiện số tài
  khoản tool cùng live, giãn/trần toàn cục và username nào đang do Tài khoản
  A/B giữ; không hiện email/mật khẩu/session. Bản ghi điều phối dùng chung
  `app_meta.key='coordination'` như Facebook nên hai instance đồng thời chỉ
  một ghi thắng transaction, lượt thua chạy lại trên state mới.


## Quản trị, OTP và lịch sử phiên bản

- Route quản trị: `/#admin`. Chỉ tài khoản `admin` đã xác thực OTP email mới gọi được API `admin*`; user thường nhận 403.
- Đăng nhập admin: email + mật khẩu, sau đó OTP 6 số gửi qua Resend, hết hạn 5 phút, tối đa 5 lần thử, dùng một lần. Server chỉ lưu HMAC của OTP, không log OTP.
- Cấu hình bắt buộc trên Vercel: `RESEND_API_KEY` và `ADMIN_OTP_FROM` (địa chỉ gửi thuộc domain đã xác thực trong Resend). Chưa cấu hình thì đăng nhập admin bị chặn an toàn với thông báo cấu hình, không giả lập OTP.
- Đổi mật khẩu: nhập mật khẩu hiện tại + mật khẩu mới trong ô password; server hash scrypt, thu hồi session cũ và phát session mới. Admin reset mật khẩu tài khoản khác phải nhập lại mật khẩu admin.
- Admin CRUD tài khoản (tạo, phân quyền admin/user, khóa/mở, xóa tài khoản không thuộc cấu hình hệ thống), Page/token dạng che, kho comment, prompt/persona/rules, Gemini/model/key dạng che, hàng chờ/log, tỉ lệ kho/host và dừng khẩn cấp toàn bộ.
- Mọi thao tác admin ghi audit log. Trước mỗi chỉnh sửa admin, hệ thống lưu snapshot phiên bản đã loại bỏ mật khẩu/token/API key rõ; khôi phục tạo phiên bản mới và giữ nguyên secret hiện tại, không xóa lịch sử.

## Tự khởi động worker (29/12/2026)
Hook Muse `auto-cmt-worker-watcher` poll 30s chạy `scripts/worker_watcher.py`:
đọc phiên bằng action `workerPeek` (chỉ đọc, không giả heartbeat), phiên FB
`running` + có liveUrl mà không có worker đúng email/url (hoặc heartbeat cũ
>180s) thì tự khởi động `worker.py` bằng venv `~/workspace/.venv-yt`, khóa từ
`.env.worker.local`, `YTDLP_NO_CHECK_CERT=1`. Chống trùng bằng flock + kiểm
tra tiến trình, cooldown 120s, tối đa 5 lần/giờ/url. Log:
`/tmp/auto-cmt-watcher.log`, `/tmp/auto-cmt-worker-auto.log`. Chỉ FB; TikTok
cần profile trình duyệt đăng nhập sẵn nên chưa tự khởi động.
