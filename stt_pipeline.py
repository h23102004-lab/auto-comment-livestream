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
import html
import importlib.util
import os
import re
import shutil
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

ENGINES = ("phowhisper", "faster-whisper")
# faster-whisper là mặc định chạy được ngay với requirements.txt;
# PhoWhisper cần thêm transformers hoặc bản CTranslate2 riêng.
DEFAULT_ENGINE = "faster-whisper"
DEFAULT_CHUNK_SEC = 20
FIRST_CHUNK_SEC = 15  # STT dự phòng: đoạn đầu đủ dài để nghe đúng hơn
CC_POLL_SEC = 2.0
CC_SILENCE_FALLBACK_SEC = 75.0
STT_INITIAL_PROMPT = (
    "Livestream Seoul Center tư vấn thẩm mỹ: triệt lông nano đầu lạnh, "
    "phun xăm, phun mày, phun môi, Rejuran Healer, body hoàng gia, "
    "deal hời, giá tốt, ưu đãi 899K, comment, inbox, livestream, "
    "chị yêu, tình yêu, lăn tăn, thắc mắc, tư vấn, hỗ trợ.")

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



# --- CC/caption track Facebook (nguồn chính khi live có CC) -----------------
# Facebook live ASR captions nằm trong DASH manifest dạng Representation
# wvtt (text-default), yt-dlp --list-subs không liệt kê. Segment .m4t chứa
# box vttc/payl là text UTF-8. Ưu tiên nguồn này vì đúng tiếng Việt hơn
# faster-whisper small rõ rệt (kiểm chứng live Seoul Center 25/12/2026).

def normalize_transcript_text(text):
    text = unicodedata.normalize("NFC", html.unescape(str(text or "")))
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip(" \t\r\n\x00")
    text = re.sub(r"\s+([,.!?;:])", r"\1", text)
    return text


def parse_wvtt_payloads(data):
    """Bóc text từ các box payl trong segment WebVTT-in-MP4 (.m4t)."""
    out = []
    i = 0
    while True:
        j = data.find(b"payl", i)
        if j < 4:
            break
        size = struct.unpack(">I", data[j - 4:j])[0]
        if size < 8 or j - 4 + size > len(data):
            break
        raw = data[j + 4:j - 4 + size]
        text = normalize_transcript_text(raw.decode("utf-8", "ignore"))
        if text:
            out.append(text)
        i = j + 4
    return out


def _fetch_bytes(url, timeout=30):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    ctx = None
    if os.environ.get("YTDLP_NO_CHECK_CERT", "").strip().lower() in ("1", "true", "yes"):
        ctx = ssl._create_unverified_context()
    with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
        return resp.read()


def parse_caption_manifest(mpd_bytes, manifest_url):
    """Trả (media_template_url, [(segment_time, duration_sec), ...]) hoặc None."""
    try:
        root = ET.fromstring(mpd_bytes)
    except ET.ParseError:
        return None
    for rep in root.iter():
        if not rep.tag.endswith("Representation"):
            continue
        if rep.get("codecs") != "wvtt" and not str(rep.get("id", "")).startswith("text"):
            continue
        template = None
        segments = []
        for node in rep.iter():
            if node.tag.endswith("SegmentTemplate"):
                template = node
            elif node.tag.endswith("S") and node.get("t") is not None:
                t = int(node.get("t"))
                d = int(node.get("d") or 4166)
                repeat = int(node.get("r") or 0)
                for k in range(repeat + 1):
                    segments.append((t + k * d, d / 1000.0))
        if template is not None and template.get("media") and segments:
            media = urllib.parse.urljoin(manifest_url, template.get("media"))
            return media, segments
    return None


class FacebookCaptionSource:
    """Poll CC segment mới từ DASH manifest của Facebook live."""

    def __init__(self, url, fetch_bytes=None, stream_url_fn=None):
        self.url = url
        self.fetch_bytes = fetch_bytes or _fetch_bytes
        self.stream_url_fn = stream_url_fn or get_stream_url
        self.manifest_url = None
        self.seen = set()
        self.started = False
        self.available = None  # None=chưa probe, True/False sau probe

    def _manifest(self):
        if not self.manifest_url:
            self.manifest_url = self.stream_url_fn(self.url)
        return self.manifest_url

    def poll(self):
        """Trả [(text, duration_sec)] segment CC mới; [] nếu chưa có/không có CC."""
        try:
            manifest_url = self._manifest()
            parsed = parse_caption_manifest(
                self.fetch_bytes(manifest_url), manifest_url)
        except Exception:
            self.manifest_url = None  # manifest hết hạn: lấy lại lần sau
            if self.available is None:
                self.available = False
            return []
        if not parsed:
            self.available = False
            return []
        self.available = True
        media_template, segments = parsed
        fresh = [(t, d) for t, d in segments if t not in self.seen]
        if not self.started:
            # Cửa sổ manifest chứa ~20s gần nhất: chỉ lấy 3 segment cuối
            # (~12,5s) làm transcript đầu, tránh comment theo nội dung cũ.
            for t, _d in fresh[:-3]:
                self.seen.add(t)
            fresh = fresh[-3:]
            self.started = True
        out = []
        for t, duration in fresh:
            self.seen.add(t)
            try:
                data = self.fetch_bytes(
                    media_template.replace("$Time$", str(t)))
            except Exception:
                continue
            texts = parse_wvtt_payloads(data)
            if texts:
                out.extend((text, duration) for text in texts)
            else:
                out.append(("", duration))
        return out


def _join_caption_parts(parts):
    """Ghép segment CC, bỏ đoạn lặp nguyên văn liên tiếp."""
    out = []
    for part in parts:
        part = normalize_transcript_text(part)
        if part and (not out or out[-1] != part):
            out.append(part)
    return normalize_transcript_text(" ".join(out))


# --- STT dự phòng ------------------------------------------------------------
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
    try:
        beam = max(1, min(8, int(os.environ.get("WHISPER_BEAM", "5"))))
    except ValueError:
        beam = 5
    segments, _info = model.transcribe(
        wav_path, language="vi", vad_filter=True, beam_size=beam,
        best_of=beam, temperature=0, condition_on_previous_text=False,
        initial_prompt=os.environ.get("STT_INITIAL_PROMPT", STT_INITIAL_PROMPT),
        vad_parameters={"threshold": 0.45, "min_silence_duration_ms": 500,
                        "speech_pad_ms": 200})
    parts = []
    for seg in segments:
        # Lọc đoạn nhạc/im lặng bịa chữ: no-speech cao, logprob thấp,
        # hoặc lặp vòng (compression ratio cao).
        if getattr(seg, "no_speech_prob", 0) > 0.65:
            continue
        if getattr(seg, "avg_logprob", 0) < -1.0:
            continue
        if getattr(seg, "compression_ratio", 0) > 2.4:
            continue
        parts.append(seg.text)
    return normalize_transcript_text(" ".join(parts))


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
        return normalize_transcript_text(result.get("text", ""))
    return normalize_transcript_text(result or "")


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


def _stt_once(url, chunk, eng, capture_fn, transcribe_fn, log):
    tmpdir = tempfile.mkdtemp(prefix="auto-cmt-chunk-")
    wav = os.path.join(tmpdir, "chunk.wav")
    try:
        t0 = time.time()
        capture_fn(url, chunk, wav)
        t1 = time.time()
        text = transcribe_fn(wav, eng)
        log("STT dự phòng chunk %ds: thu audio %.1fs, STT %.1fs, transcript %d ký tự"
            % (chunk, t1 - t0, time.time() - t1, len((text or "").strip())))
        return normalize_transcript_text(text)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def iter_transcripts(url, chunk_sec=DEFAULT_CHUNK_SEC, engine=DEFAULT_ENGINE,
                     loops=0, deadline=None, config_provider=None,
                     capture_fn=None, transcribe_fn=None, caption_source=None,
                     reset_provider=None,
                     sleep=time.sleep, log=lambda msg: None,
                     backoff_base=2.0, backoff_max=60.0, max_failures=5):
    """Generator transcript: CC Facebook là nguồn chính, STT là dự phòng.

    - Live có caption track wvtt trong DASH manifest: poll segment CC
      4,166s, gom đủ chunk_sec (hoặc đủ dài) rồi yield. Đúng tiếng Việt
      hơn STT và không tốn CPU nhận diện.
    - Live không có CC: thu audio + STT như trước.
    - Có CC nhưng im lặng quá CC_SILENCE_FALLBACK_SEC: chạy 1 chunk STT
      dự phòng rồi quay lại CC.
    loops=0 nghĩa là chạy tới deadline (epoch giây) hoặc vô hạn.
    config_provider() -> (chunk_sec, engine) áp dụng cho chunk kế tiếp.
    """
    real_capture = capture_fn is None
    capture_fn = capture_fn or capture_chunk
    transcribe_fn = transcribe_fn or transcribe
    source_mode = os.environ.get("TRANSCRIPT_SOURCE", "auto").strip().lower()
    if caption_source is None and real_capture and source_mode != "stt":
        caption_source = FacebookCaptionSource(url)
    done = 0
    failures = 0
    previous = ""
    cc_buffer = []
    cc_duration = 0.0
    cc_last_text_at = time.time()
    cc_announced = False
    stt_preloaded = False
    reset_epoch = 0
    if reset_provider is not None:
        try:
            reset_epoch = int(reset_provider() or 0)
        except Exception:
            reset_epoch = 0

    def reset_changed():
        if reset_provider is None:
            return False
        try:
            return int(reset_provider() or 0) > reset_epoch
        except Exception:
            return False

    def current_config():
        chunk, eng = chunk_sec, engine
        if config_provider is not None:
            try:
                chunk, eng = config_provider()
            except Exception:
                pass
        return clamp_chunk(chunk), normalize_engine(eng)

    while True:
        if loops and done >= loops:
            return
        if deadline is not None and time.time() >= deadline:
            return
        chunk, eng = current_config()

        if reset_changed():
            # Đặt lại từ web: bỏ CC/transcript cũ, lấy lại từ segment
            # mới nhất của live (nguồn CC mới chỉ lấy 3 segment cuối).
            try:
                reset_epoch = int(reset_provider() or 0)
            except Exception:
                pass
            cc_buffer, cc_duration = [], 0.0
            cc_last_text_at = time.time()
            cc_announced = False
            previous = ""
            if real_capture and source_mode != "stt":
                caption_source = FacebookCaptionSource(url)
            elif caption_source is not None:
                if hasattr(caption_source, "seen"):
                    caption_source.seen = set()
                if hasattr(caption_source, "started"):
                    caption_source.started = False
                if hasattr(caption_source, "available"):
                    caption_source.available = None
            log("Đã đặt lại: lấy CC từ đoạn live mới nhất")

        # --- Nguồn chính: CC Facebook ---
        if caption_source is not None:
            fresh = caption_source.poll()
            if caption_source.available:
                if not cc_announced:
                    log("Nguồn transcript: CC Facebook (caption track), STT dự phòng")
                    cc_announced = True
                for text, duration in fresh:
                    cc_duration += duration
                    if text:
                        cc_buffer.append(text)
                        cc_last_text_at = time.time()
                joined = _join_caption_parts(cc_buffer)
                if joined and (cc_duration >= min(chunk, 15)
                               or cc_duration >= 12):
                    log("CC Facebook: gom %.1fs phụ đề, transcript %d ký tự"
                        % (cc_duration, len(joined)))
                    cc_buffer, cc_duration = [], 0.0
                    if reset_changed():
                        continue
                    done += 1
                    if joined != previous:
                        previous = joined
                        yield joined
                    continue
                if time.time() - cc_last_text_at < CC_SILENCE_FALLBACK_SEC:
                    sleep(CC_POLL_SEC)
                    continue
                # CC im lặng quá lâu: một chunk STT dự phòng, rồi về CC.
                log("CC Facebook im lặng %.0fs, chạy STT dự phòng một đoạn"
                    % CC_SILENCE_FALLBACK_SEC)
                cc_last_text_at = time.time()
                cc_buffer, cc_duration = [], 0.0
            else:
                log("Live không có CC/caption track, dùng STT dự phòng")
                caption_source = None

        # --- Dự phòng: thu audio + STT ---
        if not stt_preloaded:
            threading.Thread(target=preload_model, args=(eng,), daemon=True,
                             name="stt-preload").start()
            stt_preloaded = True
        if done == 0 and failures == 0 and caption_source is None:
            chunk = FIRST_CHUNK_SEC
        try:
            text = _stt_once(url, chunk, eng, capture_fn, transcribe_fn, log)
        except PipelineUnavailable:
            raise
        except Exception as exc:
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
        failures = 0
        if reset_changed():
            continue
        done += 1
        # Capture tail chồng lấn khiến STT lặp nguyên đoạn: bỏ bản lặp dài.
        if text and not (len(text) > 40 and text == previous):
            previous = text
            yield text
