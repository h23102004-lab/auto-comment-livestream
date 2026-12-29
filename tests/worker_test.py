#!/usr/bin/env python3
"""Test mock cho worker.py + stt_pipeline.py. Không gọi mạng thật.

Chạy:  python3 -m unittest tests.worker_test -v   (từ thư mục repo)
hoặc:  python3 tests/worker_test.py
"""
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import stt_pipeline
import worker

KEY = "test-worker-key-khong-duoc-lo"


class FakeResponse:
    def __init__(self, payload):
        self._data = json.dumps(payload).encode()

    def read(self):
        return self._data

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeOpener:
    """Opener giả: hàng đợi kết quả (dict payload / Exception / HTTPError)."""

    def __init__(self, results):
        self.results = list(results)
        self.requests = []

    def __call__(self, req, timeout=None):
        self.requests.append(json.loads(req.data.decode()))
        if not self.results:
            raise AssertionError("FakeOpener hết kết quả cho action "
                                 + self.requests[-1].get("action", "?"))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return FakeResponse(result)

    def actions(self):
        return [r["action"] for r in self.requests]


def http_error(code, payload=None):
    return urllib.error.HTTPError(
        "https://example.invalid/api/app", code, "err", {},
        io.BytesIO(json.dumps(payload or {"error": "loi"}).encode()))


def make_client(opener, sleeps=None, **kw):
    kw.setdefault("max_retries", 3)
    kw.setdefault("backoff_base", 1.0)
    kw.setdefault("backoff_max", 60.0)
    kw.setdefault("jitter", lambda a, b: 0)
    if sleeps is not None:
        kw["sleep"] = sleeps.append
    return worker.ApiClient("https://example.invalid", KEY,
                            "user@example.com", "fb", opener=opener, **kw)


class RetryTest(unittest.TestCase):
    def test_push_retry_roi_thanh_cong_backoff_tang_dan(self):
        sleeps = []
        opener = FakeOpener([
            urllib.error.URLError("rot mang"),
            http_error(503),
            {"ok": True, "made": 2},
        ])
        client = make_client(opener, sleeps)
        result = client.push_transcript("host noi gi do", worker.WorkerConfig())
        self.assertEqual(result["made"], 2)
        self.assertEqual(sleeps, [1.0, 2.0])  # exponential backoff
        body = opener.requests[-1]
        self.assertEqual(body["action"], "workerTranscript")
        self.assertEqual(body["key"], KEY)
        self.assertEqual(body["commentsPerChunk"], 2)

    def test_http_403_khong_retry_va_khong_lo_key(self):
        sleeps = []
        opener = FakeOpener([http_error(403, {"error": "sai key " + KEY})])
        client = make_client(opener, sleeps)
        with self.assertRaises(worker.ApiError) as ctx:
            client.push_transcript("x")
        self.assertEqual(len(opener.requests), 1)
        self.assertEqual(sleeps, [])
        self.assertNotIn(KEY, str(ctx.exception))

    def test_http_409_retryable_xung_dot_state_thi_retry(self):
        opener = FakeOpener([
            http_error(409, {"error": "State vua thay doi", "retryable": True}),
            {"ok": True, "made": 1},
        ])
        client = make_client(opener, [])
        result = client.push_transcript("host noi", worker.WorkerConfig())
        self.assertEqual(result["made"], 1)
        self.assertEqual(len(opener.requests), 2)
        # chunkId giu nguyen giua 2 lan thu -> backend dedupe, khong sinh trung
        self.assertEqual(opener.requests[0]["chunkId"],
                         opener.requests[1]["chunkId"])

    def test_http_409_claim_lech_khong_retry(self):
        opener = FakeOpener([http_error(409, {"error": "claim da het han"})])
        client = make_client(opener, [])
        with self.assertRaises(worker.ApiError):
            client.ack_job("j1", "sent", True, claim_id="sai")
        self.assertEqual(len(opener.requests), 1)

    def test_het_retry_thi_raise_retryable(self):
        opener = FakeOpener([urllib.error.URLError("down")] * 3)
        client = make_client(opener, [], max_retries=2)
        with self.assertRaises(worker.ApiError) as ctx:
            client.poll_jobs()
        self.assertTrue(ctx.exception.retryable)
        self.assertEqual(len(opener.requests), 3)


class ConfigTest(unittest.TestCase):
    def test_parse_config_phang_va_long(self):
        cfg = worker.WorkerConfig.from_api_payload(
            {"ok": True, "autoChunkSec": 25, "autoSttEngine": "faster-whisper",
             "autoCommentsPerChunk": 3})
        self.assertEqual((cfg.chunk_sec, cfg.engine, cfg.comments_per_chunk),
                         (25, "faster-whisper", 2))
        cfg2 = worker.WorkerConfig.from_api_payload(
            {"config": {"chunkSec": 15, "engine": "phowhisper",
                        "commentsPerChunk": 2}})
        self.assertEqual((cfg2.chunk_sec, cfg2.engine, cfg2.comments_per_chunk),
                         (15, "phowhisper", 2))


    def test_comments_per_chunk_kep_1_2(self):
        self.assertEqual(worker.WorkerConfig(comments_per_chunk=20).comments_per_chunk, 2)
        self.assertEqual(worker.WorkerConfig(comments_per_chunk=1).comments_per_chunk, 1)
        self.assertEqual(worker.WorkerConfig(comments_per_chunk=0).comments_per_chunk, 1)
        args = worker.build_parser().parse_args(
            ["--email", "a@b.c", "--comments-per-chunk", "20"])
        self.assertEqual(worker.apply_cli_overrides(worker.WorkerConfig(), args).comments_per_chunk, 2)

    def test_config_loi_thi_dung_mac_dinh(self):
        opener = FakeOpener([http_error(400, {"error": "action la"})])
        client = make_client(opener, [])
        cfg = client.fetch_config(worker.WorkerConfig())
        self.assertEqual((cfg.chunk_sec, cfg.engine, cfg.comments_per_chunk),
                         (20, "faster-whisper", 2))

    def test_cli_ghi_de_config_api(self):
        args = worker.build_parser().parse_args(
            ["--email", "a@b.c", "--chunk", "30", "--engine", "faster-whisper"])
        cfg = worker.apply_cli_overrides(
            worker.WorkerConfig(25, "phowhisper", 3), args)
        self.assertEqual((cfg.chunk_sec, cfg.engine, cfg.comments_per_chunk),
                         (30, "faster-whisper", 2))


class HeartbeatTest(unittest.TestCase):
    def test_heartbeat_fallback_worker_config(self):
        opener = FakeOpener([
            http_error(400, {"error": "action la"}),   # workerHeartbeat chua co
            {"ok": True, "autoChunkSec": 25},          # fallback workerConfig
            {"ok": True, "autoChunkSec": 25},          # lan sau thang config
        ])
        client = make_client(opener, [])
        self.assertIsNotNone(client.heartbeat())
        self.assertIsNotNone(client.heartbeat())
        self.assertEqual(opener.actions(),
                         ["workerHeartbeat", "workerConfig", "workerConfig"])


class TranscriptModeTest(unittest.TestCase):
    def test_push_tu_dong_transcript(self):
        opener = FakeOpener([{"ok": True}, {"ok": True}])
        client = make_client(opener, [])
        stats = worker.run_transcript_mode(
            client, worker.WorkerConfig(),
            stt_pipeline.iter_transcript_lines(
                ["TRANSCRIPT: cau mot", "", "cau hai"]),
            use_heartbeat_thread=False)
        self.assertEqual(stats["pushed"], 2)
        texts = [r["text"] for r in opener.requests]
        self.assertEqual(texts, ["cau mot", "cau hai"])

    def test_push_hong_duoc_dem_va_day_lai_khong_crash(self):
        # Lan 1: het retry (max_retries=0) -> dem. Transcript 2: flush dem
        # thanh cong roi push tiep.
        opener = FakeOpener([
            urllib.error.URLError("down"),
            {"ok": True}, {"ok": True},
        ])
        client = make_client(opener, [], max_retries=0)
        stats = worker.run_transcript_mode(
            client, worker.WorkerConfig(), iter(["mot", "hai"]),
            use_heartbeat_thread=False)
        self.assertEqual(stats, {"pushed": 2, "buffered": 0, "dropped": 0, "stopped_by_tool": False})


class TiktokModeTest(unittest.TestCase):
    def test_dry_run_poll_ack_dry_run_khong_gia_gui(self):
        opener = FakeOpener([
            {"ok": True, "jobs": [{"id": "j1", "text": "hay qua",
                                   "liveUrl": "https://tiktok.example/live"}]},
            {"ok": True},  # ack
        ])
        client = make_client(opener, [])
        client.stream = "tiktok"
        stats = worker.run_tiktok_mode(client, send_real=False, once=True,
                                       heartbeat_sec=0, sleep=lambda s: None)
        self.assertEqual(stats["dry_run"], 1)
        self.assertEqual(stats["acked"], 1)
        ack = opener.requests[-1]
        self.assertEqual(ack["action"], "workerAck")
        self.assertEqual(ack["jobId"], "j1")
        self.assertEqual(ack["status"], "dry_run")
        self.assertFalse(ack["ok"])
        self.assertTrue(ack["dryRun"])

    def test_gui_that_qua_hook_ack_sent(self):
        opener = FakeOpener([
            {"ok": True, "jobs": [{"jobId": 7, "comment": "chot don"}]},
            {"ok": True},
        ])
        client = make_client(opener, [])
        seen = []

        def hook(job):
            seen.append(job)
            return {"ok": True, "status": "sent", "externalId": "c123"}

        stats = worker.run_tiktok_mode(client, send_real=True, hook=hook,
                                       once=True, heartbeat_sec=0,
                                       sleep=lambda s: None)
        self.assertEqual(stats["acked"], 1)
        self.assertEqual(seen[0]["text"], "chot don")
        ack = opener.requests[-1]
        self.assertEqual((ack["status"], ack["ok"], ack["externalId"]),
                         ("sent", True, "c123"))

    def test_hook_loi_ack_failed_khong_crash(self):
        opener = FakeOpener([
            {"ok": True, "queue": [{"id": "j9", "text": "x"}]},
            {"ok": True},
        ])
        client = make_client(opener, [])

        def hook(job):
            raise RuntimeError("trinh duyet sap")

        stats = worker.run_tiktok_mode(client, send_real=True, hook=hook,
                                       once=True, heartbeat_sec=0,
                                       sleep=lambda s: None)
        self.assertEqual(stats["failed"], 1)
        self.assertEqual(opener.requests[-1]["status"], "failed")
        self.assertIn("trinh duyet sap", opener.requests[-1]["error"])

    def test_ack_hong_giu_lai_va_khong_thuc_thi_lai_job(self):
        # Vong 1: poll -> gui that -> ack rot mang (het retry).
        # Vong 2: poll lai thay cung job -> chi ack lai, khong gui lai.
        opener = FakeOpener([
            {"ok": True, "jobs": [{"id": "j1", "text": "mot"}]},
            urllib.error.URLError("down"),                    # ack vong 1
            {"ok": True, "jobs": [{"id": "j1", "text": "mot"}]},
            {"ok": True},                                     # ack lai
        ])
        client = make_client(opener, [], max_retries=0)
        calls = []
        import time as _time
        stats = worker.run_tiktok_mode(
            client, send_real=True,
            hook=lambda job: calls.append(job["id"]) or {"ok": True},
            once=False, heartbeat_sec=0, poll_sec=0,
            deadline=_time.time() + 0.05, sleep=lambda s: _time.sleep(0.01))
        self.assertEqual(calls, ["j1"])  # chi thuc thi mot lan
        self.assertEqual(stats["acked"], 1)
        self.assertEqual(stats["ack_pending"], 0)


class SttPipelineTest(unittest.TestCase):
    def test_capture_chunk_dung_yt_dlp_va_ffmpeg(self):
        commands = []

        def runner(cmd, capture_output, text, timeout):
            commands.append(cmd)
            # yt-dlp native: ghi file audio vào path sau -o
            # ffmpeg: ghi WAV vào arg cuối
            target = cmd[cmd.index("-o") + 1] if "-o" in cmd else cmd[-1]
            with open(target, "wb") as fh:
                fh.write(b"RIFFfake")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "chunk.wav")
            with mock.patch.object(stt_pipeline.shutil, "which",
                                   lambda name: "/usr/bin/" + name):
                stt_pipeline.capture_chunk("https://live.example/1", 25, out,
                                           runner=runner)
            self.assertTrue(os.path.getsize(out) > 0)
        self.assertIn("yt-dlp", commands[0][0])
        self.assertIn("native", commands[0])  # không để ffmpeg mở manifest
        ffmpeg_cmd = commands[1]
        self.assertIn("ffmpeg", ffmpeg_cmd[0])
        self.assertEqual(ffmpeg_cmd[ffmpeg_cmd.index("-t") + 1], "25")
        self.assertEqual(ffmpeg_cmd[ffmpeg_cmd.index("-ar") + 1], "16000")

    def test_capture_loi_khong_lo_url_stream(self):
        def runner(cmd, capture_output, text, timeout):
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="x")

        with mock.patch.object(stt_pipeline.shutil, "which",
                               lambda name: "/usr/bin/" + name):
            with self.assertRaises(stt_pipeline.CaptureError) as ctx:
                stt_pipeline.get_stream_url("https://live.example/1",
                                            runner=runner)
        self.assertNotIn("token", str(ctx.exception))

    def test_iter_transcripts_bo_qua_chunk_loi(self):
        attempts = {"n": 0}
        sleeps = []

        def capture(url, seconds, out):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise stt_pipeline.CaptureError("rot mang")

        texts = list(stt_pipeline.iter_transcripts(
            "https://live.example/1", loops=2, capture_fn=capture,
            transcribe_fn=lambda wav, engine: "host noi",
            sleep=sleeps.append))
        self.assertEqual(texts, ["host noi", "host noi"])
        self.assertEqual(sleeps, [2.0])  # backoff sau chunk loi

    def test_iter_transcripts_dung_sau_loi_lien_tiep(self):
        # Live ket thuc/bi chan: capture fail mai thi dung han, khong treo
        attempts = {"n": 0}

        def capture(url, seconds, out):
            attempts["n"] += 1
            raise stt_pipeline.CaptureError("No video found")

        with self.assertRaises(stt_pipeline.CaptureError) as ctx:
            list(stt_pipeline.iter_transcripts(
                "https://live.example/1", loops=6, capture_fn=capture,
                transcribe_fn=lambda wav, engine: "x",
                sleep=lambda s: None, max_failures=5))
        self.assertEqual(attempts["n"], 5)
        self.assertIn("5 lần liên tiếp", str(ctx.exception))

    def test_config_provider_doi_chunk_engine_tung_vong(self):
        seen = []
        configs = iter([(15, "faster-whisper"), (30, "phowhisper")])

        def capture(url, seconds, out):
            seen.append(seconds)

        list(stt_pipeline.iter_transcripts(
            "https://live.example/1", loops=2, capture_fn=capture,
            transcribe_fn=lambda wav, engine: seen.append(engine) or "x",
            config_provider=lambda: next(configs), sleep=lambda s: None))
        self.assertEqual(seen, [15, "faster-whisper", 30, "phowhisper"])  # chunk STT đầu 15s cho đúng hơn

    def test_phowhisper_thieu_transformers_tu_roi_ve_faster_whisper(self):
        def fake_find_spec(name):
            return object() if name == "faster_whisper" else None

        with mock.patch.object(stt_pipeline.importlib.util, "find_spec",
                               fake_find_spec), \
                mock.patch.dict(os.environ, {}, clear=False), \
                mock.patch.object(stt_pipeline, "_faster_whisper_transcribe",
                                  return_value="host noi") as fw:
            os.environ.pop("PHOWHISPER_CT2_MODEL", None)
            self.assertEqual(
                stt_pipeline.transcribe("chunk.wav", engine="phowhisper"),
                "host noi")
        fw.assert_called_once()

    def test_ytdlp_no_check_cert_chi_khi_bat_env(self):
        commands = []

        def runner(cmd, capture_output, text, timeout):
            commands.append(cmd)
            return subprocess.CompletedProcess(
                cmd, 0, stdout="https://stream.example/x.m3u8\n", stderr="")

        with mock.patch.object(stt_pipeline.shutil, "which",
                               lambda name: "/usr/bin/" + name):
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("YTDLP_NO_CHECK_CERT", None)
                stt_pipeline.get_stream_url("https://live.example/1",
                                            runner=runner)
            with mock.patch.dict(os.environ, {"YTDLP_NO_CHECK_CERT": "1"}):
                stt_pipeline.get_stream_url("https://live.example/1",
                                            runner=runner)
        self.assertNotIn("--no-check-certificates", commands[0])
        self.assertIn("--no-check-certificates", commands[1])

    def test_cc_facebook_parse_wvtt_va_manifest(self):
        import struct as _struct
        payload = "  triệt lông nano đầu lạnh ".encode("utf-8")
        payl = _struct.pack(">I", len(payload) + 8) + b"payl" + payload
        vttc = _struct.pack(">I", len(payl) + 8) + b"vttc" + payl
        self.assertEqual(stt_pipeline.parse_wvtt_payloads(vttc),
                         ["triệt lông nano đầu lạnh"])
        mpd = (b'<MPD xmlns="urn:mpeg:dash:schema:mpd:2011"><Period>'
               b'<AdaptationSet mimeType="application/mp4">'
               b'<Representation id="text-default" codecs="wvtt">'
               b'<SegmentTemplate media="../text-default/x-$Time$.m4t">'
               b'<SegmentTimeline><S t="1000" d="4166"/>'
               b'<S t="5166" d="4166"/></SegmentTimeline>'
               b'</SegmentTemplate></Representation></AdaptationSet>'
               b'</Period></MPD>')
        media, segments = stt_pipeline.parse_caption_manifest(
            mpd, "https://cdn.example/a/b/manifest.mpd")
        self.assertTrue(media.endswith("/text-default/x-$Time$.m4t"))
        self.assertEqual(segments, [(1000, 4.166), (5166, 4.166)])

    def test_iter_transcripts_uu_tien_cc_khong_chay_stt(self):
        class FakeCC:
            available = None

            def poll(self):
                self.available = True
                return [("triệt lông nano đầu lạnh", 4.166),
                        ("không đau không đỏ rát", 4.166),
                        ("chị yên tâm giúp em ha", 4.166)]

        texts = list(stt_pipeline.iter_transcripts(
            "https://facebook.example/live", loops=1, caption_source=FakeCC(),
            capture_fn=lambda *a: self.fail("không được thu audio khi có CC"),
            transcribe_fn=lambda *a: self.fail("không được chạy STT khi có CC"),
            sleep=lambda s: None))
        self.assertEqual(
            texts,
            ["triệt lông nano đầu lạnh không đau không đỏ rát chị yên tâm giúp em ha"])

    def test_iter_transcripts_khong_cc_roi_ve_stt(self):
        class NoCC:
            available = None

            def poll(self):
                self.available = False
                return []

        texts = list(stt_pipeline.iter_transcripts(
            "https://live.example/1", loops=1, caption_source=NoCC(),
            capture_fn=lambda url, seconds, out: None,
            transcribe_fn=lambda wav, engine: "host nói ưu đãi",
            sleep=lambda s: None))
        self.assertEqual(texts, ["host nói ưu đãi"])

    def test_iter_transcripts_dat_lai_bo_cc_cu(self):
        epoch = {"v": 0}

        class FakeCC:
            available = None

            def __init__(self):
                self.calls = 0
                self.seen = set()
                self.started = True

            def poll(self):
                self.available = True
                self.calls += 1
                if self.calls == 1:
                    epoch["v"] = 100  # web bấm Đặt lại sau đoạn CC cũ
                    return [("đoạn cũ trước reset", 4.166)]
                return [("đoạn mới nhất", 4.166),
                        ("sau khi đặt lại", 4.166),
                        ("chị yên tâm giúp em ha", 4.166)]

        texts = list(stt_pipeline.iter_transcripts(
            "https://facebook.example/live", loops=1, caption_source=FakeCC(),
            reset_provider=lambda: epoch["v"],
            capture_fn=lambda *a: self.fail("không được thu audio khi có CC"),
            transcribe_fn=lambda *a: self.fail("không được chạy STT khi có CC"),
            sleep=lambda s: None))
        self.assertEqual(
            texts, ["đoạn mới nhất sau khi đặt lại chị yên tâm giúp em ha"])

    def test_worker_config_reset_at(self):
        cfg = worker.WorkerConfig.from_api_payload(
            {"config": {"resetAt": 123456}})
        self.assertEqual(cfg.reset_at, 123456)

    def test_parse_transcript_line(self):
        self.assertEqual(stt_pipeline.parse_transcript_line("TRANSCRIPT: abc"),
                         "abc")
        self.assertEqual(stt_pipeline.parse_transcript_line("  thuong  "),
                         "thuong")
        self.assertEqual(stt_pipeline.parse_transcript_line(""), "")


class MainTest(unittest.TestCase):
    def test_main_transcript_file_fallback(self):
        opener = FakeOpener([
            {"ok": True, "autoChunkSec": 25},   # workerConfig
            http_error(400),                     # heartbeat chua co
            {"ok": True},                        # heartbeat fallback config
            {"ok": True},                        # push transcript
        ])
        rc = worker.main(
            ["--email", "user@example.com", "--minutes", "1"],
            opener=opener, environ={"WORKER_KEY": KEY},
            sleep=lambda s: None, transcript_lines=["TRANSCRIPT: xin chao"])
        self.assertEqual(rc, 0)
        push = [r for r in opener.requests
                if r["action"] == "workerTranscript"][0]
        self.assertEqual(push["text"], "xin chao")
        self.assertEqual(push["chunkSec"], 25)  # lay tu workerConfig

    def test_main_thieu_worker_key(self):
        rc = worker.main(["--email", "user@example.com"], environ={})
        self.assertEqual(rc, 2)

    def test_main_tiktok_dry_run_mac_dinh(self):
        opener = FakeOpener([
            http_error(400),                     # workerConfig chua co
            http_error(400),                     # heartbeat chua co
            http_error(400),                     # heartbeat fallback config
            {"ok": True, "jobs": [{"id": "j1", "text": "hi"}]},
            {"ok": True},                        # ack dry_run
        ])
        rc = worker.main(
            ["--mode", "tiktok-browser", "--email", "user@example.com",
             "--once", "--minutes", "1", "--heartbeat-sec", "0"],
            opener=opener, environ={"WORKER_KEY": KEY},
            sleep=lambda s: None)
        self.assertEqual(rc, 0)
        ack = [r for r in opener.requests if r["action"] == "workerAck"][0]
        self.assertEqual(ack["status"], "dry_run")
        poll = [r for r in opener.requests if r["action"] == "workerPoll"][0]
        self.assertEqual(poll["stream"], "tiktok")


class AuditFixTest(unittest.TestCase):
    def test_normalize_job_giu_claim_id(self):
        job = worker.normalize_job({"id": "j1", "text": "hi",
                                    "claimId": "c1", "idempotencyKey": "k1"})
        self.assertEqual(job["claimId"], "c1")
        self.assertEqual(job["idempotencyKey"], "k1")

    def test_capture_gioi_han_doan_tai(self):
        import inspect
        src = inspect.getsource(stt_pipeline.capture_chunk)
        # download-sections giao ffmpeg mo manifest, hong sau proxy (23/12)
        self.assertNotIn('"--download-sections"', src)
        self.assertIn("--max-filesize", src)
        self.assertIn("-sseof", src)


if __name__ == "__main__":
    unittest.main()


class AuditV2Test(unittest.TestCase):
    def test_push_transcript_gui_chunk_id_co_dinh(self):
        opener = FakeOpener([{"ok": True}])
        client = make_client(opener)
        client.push_transcript("host noi gia", chunk_id="chunk-abc")
        self.assertEqual(opener.requests[0]["chunkId"], "chunk-abc")

    def test_ack_409_bo_vinh_vien_khong_retry_vo_han(self):
        opener = FakeOpener([
            {"items": [{"id": "j1", "text": "hi.", "claimId": "c1"}]},
            http_error(409, {"error": "claim het han"}),
        ])
        client = worker.ApiClient(
            "https://example.invalid", KEY, "user@example.com", "tiktok",
            opener=opener, max_retries=0, sleep=lambda s: None, jitter=lambda a, b: 0)
        stats = worker.run_tiktok_mode(client, send_real=False, once=True,
                                       heartbeat_sec=0, sleep=lambda s: None)
        self.assertEqual(stats["ack_pending"], 0)


class FakeLocator:
    def __init__(self, page, selector):
        self.page, self.selector = page, selector
        self.first = self
    def is_visible(self, timeout=None):
        return self.selector == '[data-e2e="comment-input"]'
    def click(self, timeout=None):
        self.page.clicked = True
    def fill(self, text):
        self.page.box_text = text
    def inner_text(self, timeout=None):
        if self.selector == "body":
            return self.page.body
        return self.page.box_text
    def input_value(self, timeout=None):
        return self.page.box_text


class FakeKeyboard:
    def __init__(self, page): self.page = page
    def type(self, text, delay=None): self.page.box_text += text
    def press(self, key):
        if key == "Enter" and self.page.enter_sends:
            self.page.box_text = ""


class FakePage:
    def __init__(self, enter_sends=True, body=""):
        self.box_text, self.clicked, self.body = "", False, body
        self.enter_sends = enter_sends
        self.keyboard = FakeKeyboard(self)
    def locator(self, selector): return FakeLocator(self, selector)
    def wait_for_timeout(self, ms): pass


class TiktokBrowserHookTest(unittest.TestCase):
    def test_gui_that_kiem_chung_o_trong(self):
        page = FakePage(enter_sends=True)
        result = worker.send_comment_on_page(page, "gia bn vay cj.")
        self.assertEqual(result["status"], "sent")
        self.assertTrue(page.clicked)

    def test_bam_gui_khong_kiem_chung_duoc_needs_review(self):
        page = FakePage(enter_sends=False)
        with self.assertRaises(worker.TikTokNeedsReview):
            worker.send_comment_on_page(page, "chot 1 cai.", verify_timeout_ms=10)

    def test_chua_dang_nhap_bao_login_required(self):
        page = FakePage(body="Log in to TikTok")
        page.locator = lambda sel: FakeLocator(page, "none") if sel != "body" else FakeLocator(page, "body")
        with self.assertRaises(worker.TikTokLoginRequired):
            worker.find_comment_box(page, timeout_ms=10)

    def test_profile_rieng_tung_tai_khoan(self):
        hook = worker.TikTokBrowserHook(profile_root="/tmp/tt-profiles")
        self.assertTrue(hook.profile_dir("@Acc Một").endswith("acc-m-t") or
                        "acc" in hook.profile_dir("@Acc Một"))
        self.assertNotEqual(hook.profile_dir("acc1"), hook.profile_dir("acc2"))

    def test_job_dung_profile_theo_username_dich(self):
        hook = worker.TikTokBrowserHook(profile_root="/tmp/tt-profiles")
        seen = {}
        hook.session_page = lambda account, live_url: seen.update(
            account=account, live_url=live_url) or FakePage(enter_sends=True)
        result = hook({"id": "j1", "text": "gia bn vay cj.",
                       "pageName": "Tên hiển thị khác", "username": "acc.one",
                       "liveUrl": "https://www.tiktok.com/@shop/live"})
        self.assertEqual(result["status"], "sent")
        self.assertEqual(seen["account"], "acc.one")

    def test_web_dry_run_worker_khong_gui_that(self):
        status, ok, _, _ = worker.execute_job(
            {"id": "j1", "text": "x", "dryRun": True}, True,
            hook=lambda job: {"ok": True, "status": "sent"})
        self.assertEqual((status, ok), ("dry_run", False))

    def test_extract_jobs_liveurl_va_dryrun_tu_payload(self):
        jobs = worker.extract_jobs({"dryRun": True, "liveUrl": "https://tiktok.com/@a/live",
                                    "items": [{"id": "j1", "text": "x"}]})
        self.assertEqual(jobs[0]["liveUrl"], "https://tiktok.com/@a/live")
        self.assertTrue(jobs[0]["dryRun"])


class WorkerStopByToolTest(unittest.TestCase):
    def test_payload_stopped_thi_tat_paused_thi_khong(self):
        self.assertTrue(worker.payload_should_stop(
            {"runState": "stopped", "workerShouldStop": True}))
        self.assertTrue(worker.payload_should_stop(
            {"config": {"workerDesiredState": "stopped"}}))
        self.assertFalse(worker.payload_should_stop({"runState": "paused"}))
        self.assertFalse(worker.payload_should_stop({"runState": "running"}))

    def test_transcript_gap_tin_hieu_tat_thi_dung_khong_day_tiep(self):
        opener = FakeOpener([
            {"ok": True, "runState": "stopped", "workerShouldStop": True},
        ])
        client = make_client(opener, [], max_retries=0)
        stats = worker.run_transcript_mode(
            client, worker.WorkerConfig(), iter(["mot", "hai"]),
            use_heartbeat_thread=False)
        self.assertTrue(stats["stopped_by_tool"])
        self.assertEqual(len(opener.requests), 1)

    def test_watcher_tool_tat_thi_giet_worker_va_khong_khoi_dong_lai(self):
        import importlib.util
        path = os.path.join(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))), "scripts", "worker_watcher.py")
        spec = importlib.util.spec_from_file_location("worker_watcher", path)
        watcher = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(watcher)
        killed, started = [], []
        with mock.patch.object(watcher, "worker_key", return_value="k"), \
             mock.patch.object(watcher, "ACCOUNTS", ["a@test.vn"]), \
             mock.patch.object(watcher, "peek", return_value={
                 "runState": "stopped", "workerDesiredState": "stopped",
                 "workerShouldStop": True, "liveUrl": "https://fb/live"}), \
             mock.patch.object(watcher, "local_workers", return_value=[
                 (123, "a@test.vn", "https://fb/live", "fb", "transcript"),
                 (456, "a@test.vn", "https://tt/live", "tiktok", "tiktok-live")]), \
             mock.patch.object(watcher, "load_state", return_value={
                 "a@test.vn": {"starts": [9999999999]}}), \
             mock.patch.object(watcher, "save_state") as save_state, \
             mock.patch.object(watcher, "start_worker",
                               side_effect=lambda *a: started.append(a)), \
             mock.patch.object(watcher.os, "kill",
                               side_effect=lambda pid, sig: killed.append(pid)):
            acted = watcher.check_once()
        self.assertEqual(killed, [123], "chỉ tắt worker FB, không đụng TikTok")
        self.assertEqual(started, [], "tool tắt thì watcher không tự bật lại")
        self.assertTrue(acted[0]["stopped"])
        saved = save_state.call_args[0][0]
        self.assertEqual(saved["a@test.vn"]["starts"], [],
                         "xóa cooldown để bấm Chạy là bật ngay")
