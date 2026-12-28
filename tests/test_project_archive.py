"""Video Bazaga yuborilib Kutubxonadan o'chirilgan loyiha tiklash arxividan avvalgi holatida qaytadi."""
import itertools
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import app as app_module
import bot_section
import database as db
import project_archive
from storage import RESULTS_DIR, TTS_DIR, VIDEOS_DIR


class StoringTG:
    """Yuborilgan fayllarni saqlaydigan, getFile'da mutlaq yo'l qaytaradigan (--local kabi) soxta Bot API."""
    store: dict = {}
    dir: Path = None
    fail_zip = False
    counter = itertools.count(1)

    def __init__(self, *a, **k):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        pass

    async def post(self, url, data=None, files=None):
        method = url.rsplit("/", 1)[-1]
        ok, result = True, None
        if method == "getFile":
            result = {"file_path": str(StoringTG.store[data["file_id"]])}
        else:
            field = next(k for k in files if k != "thumbnail")
            name, fh, _ = files[field]
            if StoringTG.fail_zip and name.endswith(".zip"):
                ok = False
            else:
                fid = f"F{next(StoringTG.counter)}"
                path = StoringTG.dir / fid
                path.write_bytes(fh.read())
                StoringTG.store[fid] = path
                result = {field: {"file_id": fid}}

        class R:
            text = "ok" if ok else '{"ok":false,"description":"Bad Request"}'
            headers = {"content-type": "application/json"}

            def json(self):
                return {"ok": ok, "result": result} if ok else {"ok": False, "description": "Bad Request"}
        return R()


@pytest.fixture(scope="module")
def client():
    with TestClient(app_module.app) as c:
        assert c.post("/api/auth/login", json={"username": "admin", "password": "test-password-123"}).status_code == 200
        yield c


@pytest.fixture(autouse=True)
def fake(monkeypatch, client, tmp_path):
    monkeypatch.setattr(bot_section, "IDEA_BOT_TOKEN", "T")
    monkeypatch.setattr(bot_section.httpx, "AsyncClient", StoringTG)
    StoringTG.store, StoringTG.dir, StoringTG.fail_zip = {}, tmp_path, False
    if not db.fetchone("SELECT 1 FROM idea_profiles WHERE telegram_user_id = 888"):
        db.execute("INSERT INTO idea_profiles (id, telegram_user_id, telegram_chat_id, is_admin, created_at) "
                   "VALUES ('owner-888', 888, 888, 1, ?)", (db.now(),))


def _make_project(client):
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    top = project_archive.library_folder(owner, ["Implantologiya"])
    sub = project_archive.library_folder(owner, ["Implantologiya", "5-modul"])
    vid, job = db.new_id(), db.new_id()
    vdir, rdir, tdir = VIDEOS_DIR / vid, RESULTS_DIR / vid, TTS_DIR / job
    for d in (vdir, rdir, tdir):
        d.mkdir(parents=True, exist_ok=True)
    (vdir / "asl.mp4").write_bytes(b"ASL" * 1000)
    (rdir / "yakuniy.mp4").write_bytes(b"UZB" * 1000)
    (rdir / "dars.uz.srt").write_text("1\n00:00:00,000 --> 00:00:02,000\nSalom\n")
    (rdir / "dublyaj.mp3").write_bytes(b"MP3" * 500)
    (tdir / "seg_0001.mp3").write_bytes(b"SEG1")
    (tdir / "seg_0002.mp3").write_bytes(b"SEG2")
    db.execute("INSERT INTO videos (id, original_name, path, status, owner_id, folder_id, final_video_path, audio_path, "
               "tts_job_id, created_at, updated_at) VALUES (?, 'Modul 5 dars 1.mp4', ?, 'completed', ?, ?, ?, ?, ?, ?, ?)",
               (vid, str(vdir / "asl.mp4"), owner, sub, str(rdir / "yakuniy.mp4"), str(rdir / "dublyaj.mp3"), job,
                db.now(), db.now()))
    db.execute("INSERT INTO results (id, video_id, kind, filename, path, created_at) VALUES (?, ?, 'srt_uz', ?, ?, ?)",
               (db.new_id(), vid, "dars.uz.srt", str(rdir / "dars.uz.srt"), db.now()))
    db.execute("INSERT INTO chunks (id, video_id, chunk_index, transcript, status) VALUES (?, ?, 0, 'Привет', 'done')",
               (db.new_id(), vid))
    db.execute("INSERT INTO tts_jobs (id, title, provider, voice, status, video_id) VALUES (?, 'd', 'openai', 'alloy', "
               "'completed', ?)", (job, vid))
    for i in (1, 2):
        db.execute("INSERT INTO tts_segments (id, job_id, seg_index, text, status, audio_path) VALUES (?, ?, ?, ?, 'done', ?)",
                   (db.new_id(), job, i, f"Matn {i}", str(tdir / f"seg_000{i}.mp3")))
    db.log_line(vid, "Tarjima tugadi")
    return vid, job, top, sub


def _wait(cond, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.05)
    return False


def test_archive_then_restore_brings_project_back(client):
    vid, job, top, sub = _make_project(client)
    before = {p: Path(p).read_bytes() for p in [str(VIDEOS_DIR / vid / "asl.mp4"), str(RESULTS_DIR / vid / "yakuniy.mp4"),
                                                  str(RESULTS_DIR / vid / "dars.uz.srt"), str(TTS_DIR / job / "seg_0002.mp3")]}
    r = client.post("/api/bot/upload", data={"video_id": vid, "variant": "final", "remove_from_library": "true"})
    assert r.status_code == 200, r.text
    assert _wait(lambda: not db.fetchone("SELECT 1 FROM videos WHERE id = ?", (vid,))), "Kutubxonadan o'chmadi"
    assert not (VIDEOS_DIR / vid).exists() and not (TTS_DIR / job).exists()
    assert not db.fetchall("SELECT 1 FROM tts_segments WHERE job_id = ?", (job,))

    item = next(i for i in client.get("/api/bot/tree").json()["items"] if i["title"] == "Modul 5 dars 1")
    assert item["has_archive"]
    # papka ham o'chirilgan bo'lsa - qayta ochiladi
    client.delete(f"/api/folders/{sub}")
    r = client.post(f"/api/bot/items/{item['id']}/restore")
    assert r.status_code == 200, r.text
    assert _wait(lambda: (bot_section.RESTORE_STATE.get(item["id"]) or {}).get("status") in ("done", "error"))
    assert bot_section.RESTORE_STATE[item["id"]]["status"] == "done", bot_section.RESTORE_STATE[item["id"]]

    v = db.fetchone("SELECT * FROM videos WHERE id = ?", (vid,))
    assert v and v["status"] == "completed" and v["tts_job_id"] == job
    folder = db.fetchone("SELECT * FROM folders WHERE id = ?", (v["folder_id"],))
    assert folder["name"] == "5-modul"
    assert db.fetchone("SELECT name FROM folders WHERE id = ?", (folder["parent_id"],))["name"] == "Implantologiya"
    for p, data in before.items():
        assert Path(p).read_bytes() == data, p
    segs = db.fetchall("SELECT text, audio_path FROM tts_segments WHERE job_id = ? ORDER BY seg_index", (job,))
    assert [s["text"] for s in segs] == ["Matn 1", "Matn 2"] and Path(segs[0]["audio_path"]).read_bytes() == b"SEG1"
    assert db.fetchone("SELECT transcript FROM chunks WHERE video_id = ?", (vid,))["transcript"] == "Привет"
    assert db.fetchone("SELECT kind FROM results WHERE video_id = ?", (vid,))["kind"] == "srt_uz"
    # ikkinchi marta - allaqachon bor
    client.post(f"/api/bot/items/{item['id']}/restore")
    assert _wait(lambda: bot_section.RESTORE_STATE[item["id"]]["status"] != "running")
    assert "allaqachon" in bot_section.RESTORE_STATE[item["id"]]["message"]


def test_archive_failure_keeps_video_in_library(client):
    StoringTG.fail_zip = True
    vid, job, *_ = _make_project(client)
    client.post("/api/bot/upload", data={"video_id": vid, "variant": "final", "remove_from_library": "true"})
    assert _wait(lambda: db.fetchone("SELECT bot_upload_status s FROM videos WHERE id = ?", (vid,))["s"] in ("done", "error"))
    time.sleep(0.3)
    v = db.fetchone("SELECT * FROM videos WHERE id = ?", (vid,))
    assert v, "arxiv yuborilmagan bo'lsa video o'chmasligi kerak"
    assert "Kutubxonada qoldirildi" in (v["bot_upload_error"] or "")
    assert (TTS_DIR / job / "seg_0001.mp3").exists()


def test_restore_without_archive_is_refused(client):
    owner = bot_section._owner()
    item_id = db.new_id()
    db.execute("INSERT INTO idea_items (id, user_id, root_type, type, title, created_at, updated_at) "
               "VALUES (?, ?, 'video_base', 'video', 'Eski', ?, ?)", (item_id, owner["id"], db.now(), db.now()))
    r = client.post(f"/api/bot/items/{item_id}/restore")
    assert r.status_code == 400 and "arxivi yo'q" in r.json()["detail"]


def test_plan_splits_big_and_uploaded_files(tmp_path):
    snap = {"sizes": {"videos/x/asl.mp4": project_archive.INLINE_MAX + 1, "results/x/a.srt": 10, "results/x/f.mp4": 5}}
    uploaded = {str(project_archive.STORAGE_DIR / "results/x/f.mp4"): ["F1"]}
    zips, big, loc = project_archive.plan(snap, uploaded)
    assert big == ["videos/x/asl.mp4"] and zips == [["results/x/a.srt"]]
    assert loc["results/x/f.mp4"] == {"tg": ["F1"]} and loc["results/x/a.srt"] == {"zip": 1}


def test_bot_button_sends_lesson_back_to_server(client, monkeypatch):
    import asyncio
    import ideaflow_bot
    import video_group
    vid, job, top, sub = _make_project(client)
    db.execute("UPDATE videos SET original_name = 'Bot qaytarish.mp4' WHERE id = ?", (vid,))
    client.post("/api/bot/upload", data={"video_id": vid, "variant": "project", "remove_from_library": "true"})
    assert _wait(lambda: not db.fetchone("SELECT 1 FROM videos WHERE id = ?", (vid,)))
    item = next(i for i in client.get("/api/bot/tree").json()["items"] if i["title"] == "Bot qaytarish")
    sent = []

    async def fake_tg(method, body=None):
        sent.append((method, body or {}))
        return {"message_id": 1}
    monkeypatch.setattr(ideaflow_bot, "tg", fake_tg)
    owner = ideaflow_bot.owner_profile()
    chat = {"id": owner["telegram_chat_id"], "type": "private"}
    frm = {"id": owner["telegram_user_id"]}

    async def go():
        await video_group.handle_update({"callback_query": {"id": "c", "from": frm, "data": f"gv:i:{item['id']}",
                                                            "message": {"message_id": 5, "chat": chat}}})
        card = [b for m, b in sent if m == "sendMessage"][-1]
        assert any(b["callback_data"] == f"gv:r:{item['id']}" for row in card["reply_markup"]["inline_keyboard"] for b in row)
        await video_group.handle_update({"callback_query": {"id": "c", "from": frm, "data": f"gv:r:{item['id']}",
                                                            "message": {"message_id": 5, "chat": chat}}})
        for _ in range(200):
            if (bot_section.RESTORE_STATE.get(item["id"]) or {}).get("status") in ("done", "error"):
                break
            await asyncio.sleep(0.05)
        await asyncio.sleep(0.1)
    asyncio.run(go())
    assert bot_section.RESTORE_STATE[item["id"]]["status"] == "done", bot_section.RESTORE_STATE[item["id"]]
    assert db.fetchone("SELECT status FROM videos WHERE id = ?", (vid,))["status"] == "completed"
    assert any("serverga qaytdi" in b.get("text", "") for m, b in sent if m == "sendMessage")


def test_backfill_and_cleanup_after_days(client, monkeypatch):
    import asyncio
    import json as _json
    import ideaflow_bot
    db.set_setting(bot_section.CHANNEL_KEY, _json.dumps({"id": -100777, "title": "G", "type": "supergroup"}))
    sent = []

    async def fake_tg(method, body=None):
        sent.append((method, body or {}))
        return {"message_id": 1}
    monkeypatch.setattr(ideaflow_bot, "tg", fake_tg)
    try:
        # boshqa testlardan qolgan papkadagi videolar navbatga xalaqit bermasin
        vid, job, top, sub = _make_project(client)
        db.execute("UPDATE videos SET bot_upload_status = 'error' WHERE folder_id IS NOT NULL AND id != ?", (vid,))
        db.execute("UPDATE videos SET original_name = 'Eski papkadagi.mp4', bot_upload_status = 'none' WHERE id = ?", (vid,))

        async def go():
            assert await bot_section.backfill_once()
            for _ in range(200):
                if db.fetchone("SELECT bot_upload_status s FROM videos WHERE id = ?", (vid,))["s"] in ("done", "error"):
                    break
                await asyncio.sleep(0.05)
            v = db.fetchone("SELECT * FROM videos WHERE id = ?", (vid,))
            assert v["bot_upload_status"] == "done" and v["bot_auto"] == 1, v["bot_upload_error"]
            # yangi ochilgan - o'chirilmaydi
            db.execute("UPDATE videos SET last_opened_at = ? WHERE id = ?", (db.now(), vid))
            assert await bot_section.cleanup_once() == 0
            # 3 kun oldin ochilgan, dars ham 3 kun oldin yuborilgan - o'chiriladi (yangi arxivdan keyin)
            db.execute("UPDATE videos SET last_opened_at = '2000-01-01 00:00:00' WHERE id = ?", (vid,))
            db.execute("UPDATE idea_items SET created_at = '2000-01-01 00:00:00' WHERE id = ?", (v["bot_item_id"],))
            StoringTG.fail_zip = True  # arxiv yuborilmasa - o'chirilmaydi
            assert await bot_section.cleanup_once() == 0
            assert db.fetchone("SELECT 1 FROM videos WHERE id = ?", (vid,))
            StoringTG.fail_zip = False
            db.execute("UPDATE videos SET bot_upload_error = NULL WHERE id = ?", (vid,))
            assert await bot_section.cleanup_once() == 1
            return v["bot_item_id"]
        item_id = asyncio.run(go())
        assert not db.fetchone("SELECT 1 FROM videos WHERE id = ?", (vid,))
        assert any("serverdan o'chirildi" in b.get("text", "") for m, b in sent)
        assert db.fetchone("SELECT 1 FROM idea_attachments WHERE related_id = ? AND group_label = ?",
                           (item_id, project_archive.ARCHIVE_LABEL))
    finally:
        db.set_setting(bot_section.CHANNEL_KEY, "")


def test_cleanup_preview_endpoint(client):
    r = client.get("/api/bot/cleanup")
    assert r.status_code == 200 and {"count", "days", "bytes", "state"} <= set(r.json())
