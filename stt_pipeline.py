#!/usr/bin/env python3
"""Pipeline thu audio livestream + STT, tự chứa trong repo auto-cmt-web.

Không phụ thuộc thư mục ngoài repo. Mọi dependency nặng đều tùy chọn và
import lười (lazy), nên module này import được bằng stdlib thuần:

  - Thu audio: cần `yt-dlp` (lấy URL stream trực tiếp) + `ffmpeg`
    (cắt chunk WAV 16kHz mono). Thiếu một trong hai -> PipelineUnavailable
    với hướng dẫn fallback đọc transcript từ stdin/file.
  - STT engine "faster-whisper": cần package `faster-whisper`.
  - STT engine "phowhisper": ưu tiên `transformers` pipeline với model
    vinai/PhoWhisper-* (env PHOWHISPER_MODEL), nếu không có transformers
    thì thử faster-whisper với model chỉ định qua env PHOWHISPER_CT2_MODEL.

URL stream trực tiếp do yt-dlp trả về có thể chứa token truy cập: tuyệt đối
không log URL đó hay command line chứa nó. Mọi thông báo lỗi ở đây đều đã
được làm sạch (không kèm URL/command).
"""
import importlib.util
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

ENGINES = ("phowhisper", "faster-whisper")
# faster-whisper là mặc định chạy được ngay với requirements.txt;
# PhoWhisper cần thêm transformers hoặc bản CTranslate2 riêng.
DEFAULT_ENGINE = "faster-whisper"
DEFAULT_CHUNK_SEC = 20
FIRST_CHUNK_SEC = 8  # transcript đầu tiên về nhanh, các chunk sau theo cấu hình
_CAPTURE_OFFSETS = {}  # url -> giây đã thu (VOD không lặp đoạn đầu)


class PipelineUnavailable(RuntimeError):
    """Thiếu binary/package cần cho thu audio hoặc STT."""


class CaptureError(RuntimeError):
    """Một chunk thu/STT lỗi (phiên dài nên bỏ chunk này, thử chunk sau)."""


def normalize_engine(engine):
    e = str(engine or "").strip().lower().replace("_", "-")
    if e in ("phowhisper", "pho-whisper"):
        return "phowhisper"
    if e in ("faster-whisper", "fasterwhisper", "whisper"):
        return "faster-whisper"
    return DEFAULT_ENGINE


def clamp_chunk(seconds, default=DEFAULT_CHUNK_SEC):
    try:
        value = int(float(seconds))
    except (TypeError, ValueError):
        return default
    return max(5, min(120, value))


def find_ytdlp(which=None):
    """Trả về argv prefix cho yt-dlp, hoặc None nếu không có."""
    which = which or shutil.which
    exe = which("yt-dlp")
    if exe:
        return [exe]
    if importlib.util.find_spec("yt_dlp") is not None:
        return [sys.executable, "-m", "yt_dlp"]
    return None


def find_ffmpeg(which=None):
    return (which or shutil.which)("ffmpeg")


def capture_available(which=None):
    return bool(find_ytdlp(which) and find_ffmpeg(which))


def stt_available(engine):
    engine = normalize_engine(engine)
    if engine == "phowhisper":
        return (importlib.util.find_spec("transformers") is not None
                or importlib.util.find_spec("faster_whisper") is not None)
    return importlib.util.find_spec("faster_whisper") is not None


def require_pipeline(engine):
    """Fail-fast với hướng dẫn rõ ràng thay vì crash giữa phiên."""
    missing = []
    if not find_ytdlp():
        missing.append("yt-dlp")
    if not find_ffmpeg():
        missing.append("ffmpeg")
    if not stt_available(engine):
        missing.append("faster-whisper (hoặc transformers cho PhoWhisper)")
    if missing:
        raise PipelineUnavailable(
            "Thiếu " + ", ".join(missing) + " để tự nghe livestream. "
            "Cài bằng: pip install -r requirements.txt (ffmpeg cài qua hệ điều hành), "
            "hoặc chạy fallback: worker.py --transcript-file <file> / --stdin.")


def _run_capture(cmd, runner, timeout):
    try:
        return runner(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise CaptureError("thu audio quá thời gian chờ")
    except OSError:
        raise CaptureError("không chạy được công cụ thu audio")


def get_stream_url(url, runner=subprocess.run, timeout=60, which=None):
    """yt-dlp -g lấy URL stream trực tiếp. URL kết quả KHÔNG được log."""
    ytdlp = find_ytdlp(which)
    if not ytdlp:
        raise PipelineUnavailable("Thiếu yt-dlp để lấy stream livestream.")
    cmd = ytdlp + ["--no-playlist", "--no-warnings"]
    # Chỉ bỏ kiểm tra chứng chỉ khi người chạy chủ động bật qua env
    # (vd máy sau proxy MITM báo SSL CERTIFICATE_VERIFY_FAILED).
    if os.environ.get("YTDLP_NO_CHECK_CERT", "").strip().lower() in ("1", "true", "yes"):
        cmd.append("--no-check-certificates")
    cmd += ["-f", "bestaudio/best", "-g", url]
    proc = _run_capture(cmd, runner, timeout)
    lines = [ln.strip() for ln in (proc.stdout or "").splitlines() if ln.strip()]
    if proc.returncode != 0 or not lines:
        raise CaptureError("yt-dlp không lấy được stream (live chưa chạy, "
                           "link sai, hoặc nền tảng chặn).")
    return lines[0]


def capture_chunk(url, seconds, out_path, runner=subprocess.run,
                  which=None):
    """Cắt một chunk WAV 16kHz mono từ livestream vào out_path.

    Tải audio bằng downloader native của yt-dlp (tôn trọng proxy env),
    ffmpeg chỉ cắt/convert file local. KHÔNG dùng --download-sections:
    yt-dlp giao đoạn cắt cho ffmpeg mở manifest DASH trực tiếp, ffmpeg
    không qua proxy egress nên lỗi "Input/output error" (test live
    23/12, live Vinamilk). Native download live DASH chỉ lấy cửa sổ
    manifest gần nhất (~40 giây), ffmpeg -sseof cắt đoạn cuối local.
    """
    ffmpeg = find_ffmpeg(which)
    if not ffmpeg:
        raise PipelineUnavailable("Thiếu ffmpeg để cắt audio livestream.")
    ytdlp = find_ytdlp(which)
    if not ytdlp:
        raise PipelineUnavailable("Thiếu yt-dlp để lấy stream livestream.")
    seconds = clamp_chunk(seconds)
    tmp_audio = out_path + ".src.m4a"
    try:
        cmd = ytdlp + ["--no-playlist", "--no-warnings", "--no-part",
                       "--downloader", "native"]
        if os.environ.get("YTDLP_NO_CHECK_CERT", "").strip().lower() in ("1", "true", "yes"):
            cmd.append("--no-check-certificates")
        # Giới hạn dung lượng: live DASH native chỉ tải cửa sổ gần nhất;
        # VOD dài quá giới hạn sẽ lỗi rõ thay vì tải cả video mỗi chunk.
        cmd += ["--concurrent-fragments", "4", "--max-filesize", "60M",
                "-f", "bestaudio/best", "-o", tmp_audio, url]
        proc = _run_capture(cmd, runner, timeout=seconds + 120)
        if proc.returncode != 0 or not os.path.exists(tmp_audio) \
                or os.path.getsize(tmp_audio) == 0:
            raise CaptureError("yt-dlp không tải được audio livestream "
                               "(live chưa chạy, link sai, hoặc nền tảng chặn).")
        # Cắt đoạn cuối (host vừa nói) từ file local
        cmd = [ffmpeg, "-nostdin", "-y", "-sseof", "-%d" % seconds,
               "-i", tmp_audio,
               "-t", str(seconds), "-vn", "-ar", "16000", "-ac", "1", out_path]
        proc = _run_capture(cmd, runner, timeout=seconds + 60)
        if proc.returncode != 0 or not os.path.exists(out_path) \
                or os.path.getsize(out_path) == 0:
            raise CaptureError("ffmpeg không cắt được chunk audio từ livestream.")
        return out_path
    finally:
        try:
            os.remove(tmp_audio)
        except OSError:
            pass


# --- STT ---------------------------------------------------------------------
# Cache model theo (engine, model) để phiên 3-4 tiếng không nạp lại mỗi chunk.
_MODEL_CACHE = {}


def _faster_whisper_model(model_name):
    key = ("faster-whisper", model_name)
    model = _MODEL_CACHE.get(key)
    if model is None:
        try:
            from faster_whisper import WhisperModel
        except ImportError:
            raise PipelineUnavailable(
                "Thiếu package faster-whisper. Cài: pip install -r requirements.txt")
        model = WhisperModel(model_name, device="cpu", compute_type="int8",
                             cpu_threads=max(2, min(4, os.cpu_count() or 2)))
        _MODEL_CACHE[key] = model
    return model


def _faster_whisper_transcribe(wav_path, model_name):
    model = _faster_whisper_model(model_name)
    segments, _info = model.transcribe(
        wav_path, language="vi", vad_filter=True, beam_size=1, best_of=1,
        temperature=0, condition_on_previous_text=False,
        vad_parameters={"min_silence_duration_ms": 300})
    return " ".join(seg.text for seg in segments).strip()


def _phowhisper_transcribe(wav_path, model_name):
    key = ("phowhisper", model_name)
    pipe = _MODEL_CACHE.get(key)
    if pipe is None:
        if importlib.util.find_spec("transformers") is not None:
            from transformers import pipeline
            pipe = pipeline("automatic-speech-recognition", model=model_name)
            _MODEL_CACHE[key] = pipe
        elif os.environ.get("PHOWHISPER_CT2_MODEL"):
            return _faster_whisper_transcribe(
                wav_path, os.environ["PHOWHISPER_CT2_MODEL"])
        elif importlib.util.find_spec("faster_whisper") is not None:
            # Cấu hình cũ còn để phowhisper mà máy không có transformers/CT2:
            # tự rơi về faster-whisper thay vì chết ngay chunk đầu.
            return _faster_whisper_transcribe(
                wav_path, os.environ.get("WHISPER_MODEL", "small"))
        else:
            raise PipelineUnavailable(
                "PhoWhisper cần package transformers (xem requirements.txt) "
                "hoặc đặt PHOWHISPER_CT2_MODEL trỏ tới bản CTranslate2 để "
                "chạy qua faster-whisper; hoặc đổi engine sang faster-whisper.")
    result = pipe(wav_path)
    if isinstance(result, dict):
        return str(result.get("text", "")).strip()
    return str(result or "").strip()


def preload_model(engine=DEFAULT_ENGINE, model=None):
    """Nạp model STT sớm (chạy song song lúc thu chunk đầu)."""
    engine = normalize_engine(engine)
    try:
        if engine == "phowhisper":
            # PhoWhisper nạp qua lần transcribe đầu; faster-whisper nạp trực tiếp.
            if importlib.util.find_spec("transformers") is None:
                _faster_whisper_model(os.environ.get("PHOWHISPER_CT2_MODEL") or os.environ.get("WHISPER_MODEL", "small"))
        else:
            _faster_whisper_model(model or os.environ.get("WHISPER_MODEL", "small"))
    except Exception:
        pass  # lỗi thật sẽ hiện ở transcribe chunk đầu


def transcribe(wav_path, engine=DEFAULT_ENGINE, model=None):
    """STT một file WAV -> text tiếng Việt (rỗng nếu host không nói gì)."""
    engine = normalize_engine(engine)
    if engine == "phowhisper":
        model = model or os.environ.get("PHOWHISPER_MODEL", "vinai/PhoWhisper-small")
        return _phowhisper_transcribe(wav_path, model)
    model = model or os.environ.get("WHISPER_MODEL", "small")
    return _faster_whisper_transcribe(wav_path, model)


# --- Nguồn transcript ---------------------------------------------------------

def parse_transcript_line(line):
    """'TRANSCRIPT: ...' hoặc dòng text thường -> text; dòng rỗng -> ''."""
    text = str(line or "").strip()
    if text.upper().startswith("TRANSCRIPT:"):
        text = text[len("TRANSCRIPT:"):].strip()
    return text


def iter_transcript_lines(lines):
    for line in lines:
        text = parse_transcript_line(line)
        if text:
            yield text


def iter_transcripts(url, chunk_sec=DEFAULT_CHUNK_SEC, engine=DEFAULT_ENGINE,
                     loops=0, deadline=None, config_provider=None,
                     capture_fn=None, transcribe_fn=None,
                     sleep=time.sleep, log=lambda msg: None,
                     backoff_base=2.0, backoff_max=60.0, max_failures=5):
    """Generator transcript từ livestream, không crash vì 1 chunk lỗi.

    loops=0 nghĩa là chạy tới deadline (epoch giây) hoặc vô hạn.
    config_provider() -> (chunk_sec, engine) được gọi trước mỗi chunk để
    cấu hình mới từ API (workerConfig) áp dụng ngay cho chunk kế tiếp.
    Lỗi thu/STT: nghỉ exponential backoff rồi thử lại, nhưng lỗi liên tiếp
    quá max_failures lần (live đã kết thúc/bị chặn) thì dừng hẳn bằng
    CaptureError thay vì retry vô hạn không transcript (test live 23/12:
    yt-dlp báo No video found, worker treo 6 phút không báo gì).
    """
    capture_fn = capture_fn or capture_chunk
    transcribe_fn = transcribe_fn or transcribe
    threading.Thread(target=preload_model, args=(engine,), daemon=True,
                     name="stt-preload").start()
    done = 0
    failures = 0
    while True:
        if loops and done >= loops:
            return
        if deadline is not None and time.time() >= deadline:
            return
        chunk, eng = chunk_sec, engine
        if config_provider is not None:
            try:
                chunk, eng = config_provider()
            except Exception:
                pass  # giữ cấu hình hiện tại, không để config giết phiên
        chunk = clamp_chunk(chunk)
        if done == 0 and failures == 0:
            chunk = min(chunk, FIRST_CHUNK_SEC)
        eng = normalize_engine(eng)
        tmpdir = tempfile.mkdtemp(prefix="auto-cmt-chunk-")
        wav = os.path.join(tmpdir, "chunk.wav")
        try:
            t0 = time.time()
            capture_fn(url, chunk, wav)
            t1 = time.time()
            text = transcribe_fn(wav, eng)
            log("chunk %ds: thu audio %.1fs, STT %.1fs, transcript %d ký tự"
                % (chunk, t1 - t0, time.time() - t1, len((text or "").strip())))
        except PipelineUnavailable:
            raise  # thiếu công cụ: fail-fast, retry cũng không ích gì
        except Exception as exc:  # rớt mạng/live chập chờn: bỏ chunk, thử lại
            failures += 1
            if max_failures and failures >= max_failures:
                raise CaptureError(
                    "Thu audio/STT lỗi %d lần liên tiếp, dừng worker "
                    "(live có thể đã kết thúc hoặc bị nền tảng chặn): %s"
                    % (failures, exc)) from exc
            delay = min(backoff_max, backoff_base * (2 ** (failures - 1)))
            log("chunk lỗi %d/%d (%s: %s), thử lại sau %.0fs"
                % (failures, max_failures, type(exc).__name__, exc, delay))
            sleep(delay)
            continue
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)
        failures = 0
        done += 1
        text = (text or "").strip()
        if text:
            yield text
