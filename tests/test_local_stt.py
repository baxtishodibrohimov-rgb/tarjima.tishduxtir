"""Lokal (bepul) matn olish: faster-whisper + sherpa-onnx spikerlar, alohida jarayonda.

Haqiqiy model o'rniga soxta bola jarayon ishlatiladi (stdout'ga JSON qatorlar yozadi)."""
import asyncio
import json
import os
import stat
import sys
import textwrap
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import app as app_module
import database as db
import local_stt
import worker


@pytest.fixture(scope="module")
def client():
    with TestClient(app_module.app) as c:
        r = c.post("/api/auth/login", json={"username": "admin", "password": "test-password-123"})
        assert r.status_code == 200
        yield c


def _video(status="uploaded", diarize=1, num_speakers=None):
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    vid = db.new_id()
    db.execute("INSERT INTO videos (id, original_name, status, owner_id, duration, path, stt_provider, diarize, "
               "num_speakers, language, created_at, updated_at) VALUES (?, ?, ?, ?, 120, '/yoq/video.mp4', 'local', ?, ?, "
               "'ru', ?, ?)", (vid, "dars.mp4", status, owner, diarize, num_speakers, db.now(), db.now()))
    return vid


def test_assign_speakers_by_overlap_and_nearest():
    turns = [(0.0, 5.0, 3), (5.5, 9.0, 0), (12.0, 14.0, 3)]
    words = [{"w": "a", "s": 1.0, "e": 1.5, "spk": None},
             {"w": "b", "s": 4.8, "e": 5.8, "spk": None},   # ko'proq 2-bo'lakka tushadi
             {"w": "c", "s": 10.0, "e": 10.5, "spk": None},  # bo'shliqda - eng yaqin (2-bo'lak)
             {"w": "d", "s": 12.5, "e": 13.0, "spk": None}]
    out = local_stt.assign_speakers(words, turns)
    # Spikerlar birinchi paydo bo'lish tartibida 1, 2 ...
    assert [w["spk"] for w in out] == [1, 2, 2, 1]
    assert local_stt.assign_speakers(words, []) == words


def test_status_endpoint(client):
    d = client.get("/api/local-stt/status").json()
    assert set(d["whisper"]) == set(local_stt.MODELS)
    assert d["threads"] >= 1


def test_transcribe_rejects_when_not_installed(client, monkeypatch):
    monkeypatch.setattr(local_stt, "is_installed", lambda: False)
    vid = _video()
    r = client.post(f"/api/videos/{vid}/transcribe", data={"stt_provider": "local"})
    assert r.status_code == 400 and "o'rnatilmagan" in r.json()["detail"]


def test_transcribe_accepts_local_without_chunks_or_keys(client, monkeypatch):
    monkeypatch.setattr(local_stt, "is_installed", lambda: True)
    started = {}
    monkeypatch.setattr(worker, "start_transcription", lambda vid, *a, **kw: started.update(vid=vid, **kw))
    vid = _video()
    r = client.post(f"/api/videos/{vid}/transcribe", data={"stt_provider": "local", "diarize": "true", "num_speakers": "2"})
    assert r.status_code == 200, r.text
    assert started["vid"] == vid and started["stt_provider"] == "local" and started["num_speakers"] == 2


FAKE_CHILD = textwrap.dedent('''
    #!{python}
    import json, sys, time
    args = sys.argv[1:]
    assert args[:2] == ["-m", "local_stt"], args
    opts = dict(zip(args[2::2], args[3::2]))
    open({log!r}, "w").write(json.dumps(args))
    if {mode!r} == "slow":
        print(json.dumps({{"progress": 0.1, "message": "Matn olinmoqda: 10%"}}), flush=True)
        time.sleep(30)
    if {mode!r} == "crash":
        sys.stderr.write("Traceback...\\nMemoryError: model sig'madi\\n")
        sys.exit(1)
    print(json.dumps({{"stage": "model", "message": "Whisper 'medium' modeli tayyorlanmoqda"}}), flush=True)
    print(json.dumps({{"progress": 0.5, "message": "Matn olinmoqda: 50%"}}), flush=True)
    words = [{{"w": "Здравствуйте,", "s": 0.5, "e": 1.2, "spk": 1}}, {{"w": "коллеги.", "s": 1.3, "e": 2.0, "spk": 1}},
             {{"w": "Начнём", "s": 3.0, "e": 3.5, "spk": 2}}, {{"w": "лекцию.", "s": 3.6, "e": 4.2, "spk": 2}}]
    open(opts["--out"], "w").write(json.dumps({{"words": words, "language": "ru", "duration": 120, "speakers": 2}}))
    print(json.dumps({{"done": True}}), flush=True)
''').lstrip()


def _fake(tmp_path, monkeypatch, mode="ok"):
    script = tmp_path / f"fake_{mode}.py"
    log = tmp_path / f"args_{mode}.json"
    script.write_text(FAKE_CHILD.format(python=sys.executable, log=str(log), mode=mode))
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setattr(worker.sys, "executable", str(script))
    monkeypatch.setattr(local_stt, "is_installed", lambda: True)

    def fake_wav(src, work_dir):
        work_dir.mkdir(parents=True, exist_ok=True)
        p = work_dir / "audio16k.wav"
        p.write_bytes(b"RIFF")
        return p
    monkeypatch.setattr(worker, "extract_wav16k", fake_wav)
    return log


def test_local_transcription_end_to_end(tmp_path, monkeypatch):
    log = _fake(tmp_path, monkeypatch)
    vid = _video(diarize=1, num_speakers=2)
    db.execute("UPDATE videos SET status = 'transcribing' WHERE id = ?", (vid,))
    asyncio.run(worker.run_local_transcription(vid))
    v = db.fetchone("SELECT * FROM videos WHERE id = ?", (vid,))
    assert v["status"] == "transcription_ready", (v["message"], v["error"])
    segs = json.loads(v["transcript_segments"])
    assert "Здравствуйте" in segs[0]["text"] and segs[0].get("speaker") == 1
    assert any(s.get("speaker") == 2 for s in segs)
    args = json.loads(log.read_text())
    assert "--diarize" in args and args[args.index("--num-speakers") + 1] == "2"
    assert args[args.index("--model") + 1] == "large-v2" and args[args.index("--language") + 1] == "ru"
    cost = db.fetchone("SELECT amount_usd, detail FROM costs WHERE video_id = ? AND kind = 'stt_local'", (vid,))
    assert cost["amount_usd"] == 0 and "bepul" in cost["detail"]
    assert not (worker.CHUNKS_DIR / vid / "local").exists()


def test_local_transcription_uses_model_setting(tmp_path, monkeypatch):
    log = _fake(tmp_path, monkeypatch)
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    db.set_user_setting(owner, "local_whisper_model", "small")
    try:
        vid = _video(diarize=0)
        asyncio.run(worker.run_local_transcription(vid))
        args = json.loads(log.read_text())
        assert args[args.index("--model") + 1] == "small" and "--diarize" not in args
    finally:
        db.execute("DELETE FROM user_settings WHERE user_id = ? AND key = 'local_whisper_model'", (owner,))


def test_child_crash_shows_full_reason(tmp_path, monkeypatch):
    _fake(tmp_path, monkeypatch, mode="crash")
    vid = _video()
    asyncio.run(worker.run_local_transcription(vid))
    v = db.fetchone("SELECT blocked_reason, error FROM videos WHERE id = ?", (vid,))
    assert v["blocked_reason"] == "error"
    assert "MemoryError" in v["error"] and "chiqish kodi 1" in v["error"]


def test_cancel_kills_child(tmp_path, monkeypatch):
    _fake(tmp_path, monkeypatch, mode="slow")
    vid = _video()
    db.execute("UPDATE videos SET status = 'transcribing' WHERE id = ?", (vid,))

    async def go():
        task = asyncio.create_task(worker.run_local_transcription(vid))
        for _ in range(100):
            await asyncio.sleep(0.1)
            if (db.fetchone("SELECT progress FROM videos WHERE id = ?", (vid,))["progress"] or 0) > 5:
                break
        worker.CANCEL_FLAGS[vid] = True
        await asyncio.wait_for(task, timeout=15)
    asyncio.run(go())
    v = db.fetchone("SELECT status, blocked_reason, message FROM videos WHERE id = ?", (vid,))
    assert v["status"] == "uploaded" and v["blocked_reason"] is None and "Bekor" in v["message"]
