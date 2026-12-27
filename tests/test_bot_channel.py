"""Video Baza kanali: bot yuklagan videolar egasining yopiq Telegram kanaliga tushadi."""
import json
import time

import pytest
from fastapi.testclient import TestClient

import app as app_module
import bot_section
import database as db
import ideaflow_bot

CHANNEL_ID = -1001234567890


class FakeTG:
    calls = []
    member = {"status": "administrator", "can_post_messages": True}
    chat_type = "channel"

    def __init__(self, *a, **k):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        pass

    async def post(self, url, data=None, files=None):
        method = url.rsplit("/", 1)[-1]
        FakeTG.calls.append((method, dict(data or {})))
        if method == "getChat":
            result = {"id": CHANNEL_ID, "title": "Darslik arxiv", "type": FakeTG.chat_type}
        elif method == "getMe":
            result = {"id": 42, "username": "darslik_bot"}
        elif method == "getChatMember":
            result = FakeTG.member
        elif method in ("sendMessage", "editMessageCaption", "setMyCommands"):
            result = {"message_id": 1}
        else:
            field = next(iter(files))
            result = {field: {"file_id": f"F{len(FakeTG.calls)}"}, "message_id": 100 + len(FakeTG.calls)}

        class R:
            text = "ok"
            headers = {"content-type": "application/json"}

            def json(self):
                return {"ok": True, "result": result}
        return R()


@pytest.fixture(scope="module")
def client():
    with TestClient(app_module.app) as c:
        assert c.post("/api/auth/login", json={"username": "admin", "password": "test-password-123"}).status_code == 200
        yield c


@pytest.fixture(autouse=True)
def fake(monkeypatch, client):
    monkeypatch.setattr(bot_section, "IDEA_BOT_TOKEN", "T")
    monkeypatch.setattr(bot_section.httpx, "AsyncClient", FakeTG)
    FakeTG.calls = []
    FakeTG.member = {"status": "administrator", "can_post_messages": True}
    FakeTG.chat_type = "channel"
    if not db.fetchone("SELECT 1 FROM idea_profiles WHERE telegram_user_id = 888"):
        db.execute("INSERT INTO idea_profiles (id, telegram_user_id, telegram_chat_id, is_admin, created_at) "
                   "VALUES ('owner-888', 888, 888, 1, ?)", (db.now(),))
    yield
    db.set_setting(bot_section.CHANNEL_KEY, "")


def test_parse_chat_ref():
    p = bot_section._parse_chat_ref
    assert p("-1001234567890") == "-1001234567890"
    assert p("1234567890") == "-1001234567890"
    assert p("https://t.me/c/1234567890/5") == "-1001234567890"
    assert p("t.me/darslik_arxiv") == "@darslik_arxiv"
    assert p("@darslik_arxiv") == "@darslik_arxiv"
    with pytest.raises(Exception):
        p("salom dunyo")


def test_bot_admin_in_channel_is_remembered():
    asyncio_update = {"chat": {"id": CHANNEL_ID, "title": "Darslik arxiv", "type": "channel"},
                      "new_chat_member": {"status": "administrator", "can_post_messages": True}}
    bot_section.remember_chat_membership(asyncio_update)
    seen = bot_section._json_setting(bot_section.SEEN_KEY, [])
    assert seen[0]["id"] == CHANNEL_ID and seen[0]["can_post"]
    bot_section.remember_chat_membership({**asyncio_update, "new_chat_member": {"status": "left"}})
    assert not any(c["id"] == CHANNEL_ID for c in bot_section._json_setting(bot_section.SEEN_KEY, []))
    # Shaxsiy chat e'tiborga olinmaydi
    bot_section.remember_chat_membership({"chat": {"id": 5, "type": "private"}, "new_chat_member": {"status": "member"}})


def test_set_channel_verifies_and_sends_test_message(client):
    r = client.post("/api/bot/channel", data={"chat": "-1001234567890"})
    assert r.status_code == 200, r.text
    assert r.json()["channel"]["title"] == "Darslik arxiv"
    methods = [m for m, _ in FakeTG.calls]
    assert methods == ["getChat", "getMe", "getChatMember", "sendMessage"]
    assert client.get("/api/bot/channel").json()["channel"]["id"] == CHANNEL_ID


def test_set_channel_rejects_when_bot_not_admin(client):
    FakeTG.member = {"status": "member"}
    r = client.post("/api/bot/channel", data={"chat": "@darslik_arxiv"})
    assert r.status_code == 400 and "admin emas" in r.json()["detail"]
    FakeTG.member = {"status": "administrator", "can_post_messages": False}
    r = client.post("/api/bot/channel", data={"chat": "@darslik_arxiv"})
    assert r.status_code == 400 and "Xabar joylash" in r.json()["detail"]
    assert bot_section.video_base_channel() is None


def _upload_cloud(client):
    init = client.post("/api/videos/upload/init", data={"original_name": "Kanal dars.mp4", "total_size": 4000,
                                                        "kind": "cloud", "file_kind": "video"}).json()
    client.post(f"/api/videos/upload/{init['upload_id']}/chunk", data={"offset": 0}, files={"chunk": ("c", b"\0" * 4000)})
    return client.post(f"/api/videos/upload/{init['upload_id']}/complete").json()["cloud_file_id"]


def _wait_done(cid):
    for _ in range(100):
        row = db.fetchone("SELECT bot_upload_status FROM cloud_files WHERE id = ?", (cid,))
        if not row or row["bot_upload_status"] in ("done", "error"):
            return
        time.sleep(0.05)


def test_upload_goes_to_channel_when_set(client):
    client.post("/api/bot/channel", data={"chat": "-1001234567890"})
    FakeTG.calls = []
    cid = _upload_cloud(client)
    assert client.post("/api/bot/upload-cloud", data={"cloud_file_id": cid, "remove_from_library": "false"}).status_code == 200
    _wait_done(cid)
    sends = [d for m, d in FakeTG.calls if m == "sendVideo"]
    assert sends and str(sends[-1]["chat_id"]) == str(CHANNEL_ID)


def test_upload_goes_to_private_chat_without_channel(client):
    FakeTG.calls = []
    cid = _upload_cloud(client)
    assert client.post("/api/bot/upload-cloud", data={"cloud_file_id": cid, "remove_from_library": "false"}).status_code == 200
    _wait_done(cid)
    sends = [d for m, d in FakeTG.calls if m == "sendVideo"]
    owner = ideaflow_bot.owner_profile()
    assert sends and str(sends[-1]["chat_id"]) == str(owner["telegram_chat_id"])


def test_clear_channel(client):
    client.post("/api/bot/channel", data={"chat": "-1001234567890"})
    assert client.delete("/api/bot/channel").json()["channel"] is None
    assert bot_section.video_base_channel() is None


def test_hashtag_rules():
    h = bot_section.hashtag
    assert h("Damir Muhammadiyev") == "#Damir_Muhammadiyev"
    assert h("O'zbekcha") == "#Ozbekcha" and h("Oʻzbekcha") == "#Ozbekcha"
    assert h("5-modul") == "#5_modul"
    assert h("Имплантология (база)") == "#Имплантология_база"
    assert h("2024") == "" and h("—") == ""


def test_caption_has_name_path_and_tags():
    c = bot_section.post_caption("Modul 5 dars 1", "🇺🇿 O'zbekcha video", ["Implantologiya", "Damir Muhammadiyev", "5-modul"],
                                 "video", "#dars_ab12cd", (2, 3))
    lines = c.split("\n")
    assert lines[0] == "🎬 Modul 5 dars 1 — 🇺🇿 O'zbekcha video — 2/3-qism"
    assert lines[1] == "📍 Video Baza / Implantologiya / Damir Muhammadiyev / 5-modul"
    assert lines[2] == "#Implantologiya #Damir_Muhammadiyev #5_modul #video #dars_ab12cd"
    long = bot_section.post_caption("x" * 3000, None, ["A"], "file", "#dars_1", None)
    assert len(long) <= 1024 and long.endswith("#A #fayl #dars_1")


def test_channel_post_caption_uses_folder_tags(client):
    client.post("/api/bot/channel", data={"chat": "-1001234567890"})
    top = client.post("/api/bot/folders", data={"name": "Implantologiya"}).json()["id"]
    sub = client.post("/api/bot/folders", data={"name": "5-modul", "parent_id": top}).json()["id"]
    FakeTG.calls = []
    cid = _upload_cloud(client)
    client.post("/api/bot/upload-cloud", data={"cloud_file_id": cid, "folder_id": sub, "remove_from_library": "false"})
    _wait_done(cid)
    cap = [d for m, d in FakeTG.calls if m == "sendVideo"][-1]["caption"]
    assert cap.startswith("🎬 Kanal dars\n📍 Video Baza / Implantologiya / 5-modul\n")
    assert "#Implantologiya #5_modul #video #dars_" in cap


class FakeAlbumTG(FakeTG):
    async def post(self, url, data=None, files=None):
        method = url.rsplit("/", 1)[-1]
        if method != "sendMediaGroup":
            return await super().post(url, data=data, files=files)
        media = json.loads(data["media"])
        FakeTG.calls.append((method, {"chat_id": data["chat_id"], "media": media, "files": sorted(files)}))
        result = [{"message_id": i, "video": {"file_id": f"A{i}"}} for i in range(len(media))]

        class R:
            text = "ok"

            def json(self):
                return {"ok": True, "result": result}
        return R()


def _final_video(tmp_path, name):
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    vid = db.new_id()
    f = tmp_path / f"{vid}.mp4"
    f.write_bytes(b"\0" * 3000)
    db.execute("INSERT INTO videos (id, original_name, status, owner_id, final_video_path, created_at, updated_at) "
               "VALUES (?, ?, 'completed', ?, ?, ?, ?)", (vid, name, owner, str(f), db.now(), db.now()))
    return vid


def test_album_sends_one_media_group_to_channel(client, monkeypatch, tmp_path):
    monkeypatch.setattr(bot_section.httpx, "AsyncClient", FakeAlbumTG)
    client.post("/api/bot/channel", data={"chat": "-1001234567890"})
    folder = client.post("/api/bot/folders", data={"name": "6-modul"}).json()["id"]
    ids = [_final_video(tmp_path, f"Modul 6 dars {i}.mp4") for i in (1, 2, 3)]
    FakeTG.calls = []
    r = client.post("/api/bot/upload-album", data={"video_ids": ",".join(ids), "folder_id": folder})
    assert r.status_code == 200, r.text
    for _ in range(100):
        if all(db.fetchone("SELECT bot_upload_status s FROM videos WHERE id = ?", (i,))["s"] in ("done", "error") for i in ids):
            break
        time.sleep(0.05)
    groups = [d for m, d in FakeTG.calls if m == "sendMediaGroup"]
    assert len(groups) == 1 and str(groups[0]["chat_id"]) == str(CHANNEL_ID)
    media = groups[0]["media"]
    assert [m["caption"].split("\n")[0] for m in media] == [f"🎬 Modul 6 dars {i}" for i in (1, 2, 3)]
    assert all("#6_modul #video" in m["caption"] for m in media)
    for vid in ids:
        v = db.fetchone("SELECT bot_upload_status, bot_item_id FROM videos WHERE id = ?", (vid,))
        assert v["bot_upload_status"] == "done" and v["bot_item_id"]
    tree = client.get("/api/bot/tree").json()
    assert sum(1 for i in tree["items"] if i["folder_id"] == folder) == 3


def test_album_validation(client, tmp_path):
    one = _final_video(tmp_path, "Yolg'iz.mp4")
    r = client.post("/api/bot/upload-album", data={"video_ids": one})
    assert r.status_code == 400 and "2 tadan" in r.json()["detail"]
    r = client.post("/api/bot/upload-album", data={"video_ids": f"{one},yoq-video"})
    assert r.status_code == 404


def test_auto_send_when_learning_ready_and_in_folder_then_follow_folder(client, tmp_path):
    import asyncio
    client.post("/api/bot/channel", data={"chat": "-1001234567890"})
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    vid = _final_video(tmp_path, "Avto dars.mp4")
    exp = tmp_path / "learning_export.mp4"
    exp.write_bytes(b"\0" * 2000)
    db.execute("INSERT INTO learning_tracks (id, video_id, export_status, export_video_path) VALUES (?, ?, 'ready', ?)",
               (db.new_id(), vid, str(exp)))
    # papkasiz - yuborilmaydi
    asyncio.run(bot_section.sync_library_video(vid))
    assert db.fetchone("SELECT bot_upload_status s FROM videos WHERE id = ?", (vid,))["s"] in (None, "none")
    import project_archive
    folder = project_archive.library_folder(owner, ["Avto Implant", "Avto 1-modul"])
    FakeTG.calls = []
    r = client.post(f"/api/videos/{vid}/folder", data={"folder_id": folder})
    assert r.status_code == 200, r.text
    for _ in range(100):
        if db.fetchone("SELECT bot_upload_status s FROM videos WHERE id = ?", (vid,))["s"] == "done":
            break
        time.sleep(0.05)
    v = db.fetchone("SELECT * FROM videos WHERE id = ?", (vid,))
    assert v["bot_upload_status"] == "done" and v["bot_auto"] == 1, v["bot_upload_error"]
    item = db.fetchone("SELECT * FROM idea_items WHERE id = ?", (v["bot_item_id"],))
    assert ideaflow_bot.folder_path(item["user_id"], item["folder_id"]) == "Avto Implant / Avto 1-modul"
    caps = [d["caption"] for m, d in FakeTG.calls if m == "sendVideo"]
    assert caps and all("#Avto_Implant #Avto_1_modul" in c for c in caps)
    assert db.fetchone("SELECT 1 FROM videos WHERE id = ?", (vid,))  # o'chirilmadi
    # papkasi o'zgarsa - Video Bazada ham ko'chadi va postlar heshteglari tahrirlanadi
    other = project_archive.library_folder(owner, ["Avto Ortodontiya"])
    FakeTG.calls = []
    client.post(f"/api/videos/{vid}/folder", data={"folder_id": other})
    for _ in range(100):
        if any(m == "editMessageCaption" for m, _ in FakeTG.calls):
            break
        time.sleep(0.05)
    item = db.fetchone("SELECT * FROM idea_items WHERE id = ?", (v["bot_item_id"],))
    assert ideaflow_bot.folder_path(item["user_id"], item["folder_id"]) == "Avto Ortodontiya"
    edits = [d for m, d in FakeTG.calls if m == "editMessageCaption"]
    assert edits and all("#Avto_Ortodontiya" in d["caption"] and "Avto_Implant" not in d["caption"] for d in edits)
    assert str(edits[0]["chat_id"]) == str(CHANNEL_ID) and edits[0]["message_id"]


def test_auto_item_gets_later_variants_and_new_archive(client, tmp_path):
    import asyncio
    client.post("/api/bot/channel", data={"chat": "-1001234567890"})
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    vid = _final_video(tmp_path, "Keyin variant.mp4")
    exp = tmp_path / "le.mp4"
    exp.write_bytes(b"\0" * 2000)
    db.execute("INSERT INTO learning_tracks (id, video_id, export_status, export_video_path) VALUES (?, ?, 'ready', ?)",
               (db.new_id(), vid, str(exp)))
    import project_archive
    folder = project_archive.library_folder(owner, ["Keyin papka"])
    client.post(f"/api/videos/{vid}/folder", data={"folder_id": folder})

    def wait_done():
        for _ in range(200):
            if db.fetchone("SELECT bot_upload_status s FROM videos WHERE id = ?", (vid,))["s"] in ("done", "error"):
                return
            time.sleep(0.05)
    wait_done()
    item_id = db.fetchone("SELECT bot_item_id FROM videos WHERE id = ?", (vid,))["bot_item_id"]
    labels = lambda: [g[1] for g in ideaflow_bot.item_groups(item_id)]
    assert "🗄 Tiklash arxivi" in labels()
    old_archive = db.fetchone("SELECT tg_message_id FROM idea_attachments WHERE related_id = ? AND group_label = ?",
                              (item_id, "🗄 Tiklash arxivi"))["tg_message_id"]
    sub = tmp_path / "sub.mp4"
    sub.write_bytes(b"\1" * 2500)
    db.execute("UPDATE videos SET subtitled_video_path = ?, subtitled_video_status = 'ready' WHERE id = ?", (str(sub), vid))
    FakeTG.calls = []
    client.post(f"/api/videos/{vid}/folder", data={"folder_id": folder})  # sinxron ilova loop'ida
    time.sleep(0.2)
    wait_done()
    assert "🇺🇿 O'zbekcha video, subtitrli" in labels()
    assert labels().count("🗄 Tiklash arxivi") == 1
    new_archive = db.fetchone("SELECT tg_message_id FROM idea_attachments WHERE related_id = ? AND group_label = ?",
                              (item_id, "🗄 Tiklash arxivi"))["tg_message_id"]
    assert new_archive != old_archive
    assert any(m == "editMessageCaption" and "Eski arxiv" in d["caption"] for m, d in FakeTG.calls)
    # o'zgarishsiz qayta sinxron - hech narsa yuborilmaydi
    FakeTG.calls = []
    asyncio.run(bot_section.sync_library_video(vid))
    assert not [m for m, _ in FakeTG.calls if m.startswith("send")]


def test_auto_send_on_folder_without_learning(client, tmp_path):
    client.post("/api/bot/channel", data={"chat": "-1001234567890"})
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    vid = _final_video(tmp_path, "Learningsiz.mp4")
    import project_archive
    folder = project_archive.library_folder(owner, ["Learningsiz papka"])
    client.post(f"/api/videos/{vid}/folder", data={"folder_id": folder})
    for _ in range(200):
        if db.fetchone("SELECT bot_upload_status s FROM videos WHERE id = ?", (vid,))["s"] in ("done", "error"):
            break
        time.sleep(0.05)
    v = db.fetchone("SELECT * FROM videos WHERE id = ?", (vid,))
    assert v["bot_upload_status"] == "done" and v["bot_auto"] == 1
    assert "🗄 Tiklash arxivi" in [g[1] for g in ideaflow_bot.item_groups(v["bot_item_id"])]
