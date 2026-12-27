"""Video Baza yopiq guruhda: /video - papkalar tugmalar bilan, tanlangan dars guruhga chiqariladi."""
import asyncio
import json

import pytest

import bot_section
import database as db
import ideaflow_bot
import video_group

GROUP = -1009876543210


@pytest.fixture
def sent(monkeypatch):
    calls = []

    async def fake_tg(method, body=None):
        calls.append((method, body or {}))
        return {"message_id": 7}
    monkeypatch.setattr(ideaflow_bot, "tg", fake_tg)
    monkeypatch.setattr(ideaflow_bot, "_spawn", lambda coro: asyncio.ensure_future(coro))
    db.set_setting(bot_section.CHANNEL_KEY, json.dumps({"id": GROUP, "title": "Video ombor", "type": "supergroup"}))
    owner = ideaflow_bot.owner_profile()
    if not owner:
        db.execute("INSERT INTO idea_profiles (id, telegram_user_id, telegram_chat_id, is_admin, created_at) "
                   "VALUES ('owner-777', 777, 777, 1, ?)", (db.now(),))
        owner = ideaflow_bot.owner_profile()
    yield calls, owner
    db.set_setting(bot_section.CHANNEL_KEY, "")


def _folder(owner, name, parent=None):
    fid = db.new_id()
    db.execute("INSERT INTO idea_folders (id, user_id, parent_folder_id, root_type, name, created_at, updated_at) "
               "VALUES (?, ?, ?, 'video_base', ?, ?, ?)", (fid, owner["id"], parent, name, db.now(), db.now()))
    return fid


def _item(owner, title, folder, files):
    iid = db.new_id()
    db.execute("INSERT INTO idea_items (id, user_id, folder_id, root_type, type, title, created_at, updated_at) "
               "VALUES (?, ?, ?, 'video_base', 'video', ?, ?, ?)", (iid, owner["id"], folder, title, db.now(), db.now()))
    for order, (kind, label, fid) in enumerate(files):
        db.execute("INSERT INTO idea_attachments (id, user_id, related_type, related_id, file_kind, file_name, "
                   "telegram_file_id, group_label, group_order, created_at) VALUES (?, ?, 'item', ?, ?, 'f', ?, ?, ?, ?)",
                   (db.new_id(), owner["id"], iid, kind, fid, label, order if order < 2 else 1001, db.now()))
    return iid


def run(coro):
    return asyncio.run(coro)


def test_group_browse_and_send(sent):
    calls, owner = sent
    top = _folder(owner, "Implantologiya")
    mod = _folder(owner, "5-modul", top)
    iid = _item(owner, "Dars 1", mod, [("video", "🇺🇿 O'zbekcha video", "V1"), ("file", "📄 SRT", "S1"),
                                       ("file", "🗄 Tiklash arxivi", "Z1")])
    msg = {"message_id": 1, "chat": {"id": GROUP, "type": "supergroup"}, "from": {"id": 5}, "text": "/video@darslik_bot"}
    assert run(video_group.handle_update({"message": msg}))
    method, body = calls[-1]
    assert method == "sendMessage" and "Video Baza" in body["text"]
    buttons = [b for row in body["reply_markup"]["inline_keyboard"] for b in row]
    assert any(b["callback_data"] == f"gv:f:{top}" for b in buttons)

    cb = {"id": "c1", "data": f"gv:f:{mod}", "message": {"message_id": 9, "chat": {"id": GROUP}}}
    assert run(video_group.handle_update({"callback_query": cb}))
    edit = next(b for m, b in calls if m == "editMessageText")
    assert "Implantologiya / 5-modul" in edit["text"]
    assert any(b["callback_data"] == f"gv:i:{iid}" for row in edit["reply_markup"]["inline_keyboard"] for b in row)

    # guruhda dars bosilsa - faqat Learning video (Learning yo'q bo'lsa - aytadi)
    calls.clear()
    run(video_group.handle_update({"callback_query": {**cb, "data": f"gv:i:{iid}"}}))
    assert not [m for m, _ in calls if m == "sendVideo"]
    assert "Learning videosi hali tayyor emas" in [b for m, b in calls if m == "sendMessage"][-1]["text"]
    lid = _item(owner, "Dars 2", mod, [("video", "🎬 Ruscha video (asl)", "R2"), ("video", "🎓 Learning video (ruscha o'rganish)", "L2"),
                                       ("file", "📄 SRT", "S2")])
    calls.clear()
    run(video_group.handle_update({"callback_query": {**cb, "data": f"gv:i:{lid}"}}))
    vids = [b for m, b in calls if m == "sendVideo"]
    assert [v["video"] for v in vids] == ["L2"] and vids[0]["chat_id"] == GROUP
    assert "#Implantologiya #5_modul #video" in vids[0]["caption"]
    # botning o'zida (shaxsiy chat) - to'liq dars kartasi
    card, _ = video_group.lesson_card(lid)
    _, kb = video_group.lesson_card(lid)
    labels = [b["text"] for row in kb for b in row]
    assert labels == ["🎬 Ruscha video (asl)", "🎓 Learning video (ruscha o'rganish)", "📄 SRT", "⬅️ Papkaga"]


def test_other_groups_and_chatter_are_ignored(sent):
    calls, _ = sent
    assert run(video_group.handle_update({"message": {"chat": {"id": GROUP, "type": "supergroup"}, "text": "salom"}}))
    assert run(video_group.handle_update({"message": {"chat": {"id": -100555, "type": "supergroup"}, "text": "/video"}}))
    assert calls == []
    assert not run(video_group.handle_update({"message": {"chat": {"id": 5, "type": "private"}, "text": "/video"}}))


def test_group_migration_updates_setting(sent):
    run(video_group.handle_update({"message": {"chat": {"id": GROUP, "type": "group"}, "migrate_to_chat_id": -100111}}))
    assert bot_section.video_base_channel()["id"] == -100111


def test_send_whole_folder(sent):
    calls, owner = sent
    mod = _folder(owner, "Butun modul")
    for t in ("A dars", "B dars"):
        _item(owner, t, mod, [("video", "🎬 Ruscha video (asl)", f"R-{t}"), ("video", "🎓 Learning video", f"V-{t}")])
    run(video_group.handle_update({"callback_query": {"id": "c", "data": f"gv:a:{mod}",
                                                      "message": {"message_id": 3, "chat": {"id": GROUP}}}}))
    assert [b["video"] for m, b in calls if m == "sendVideo"] == ["V-A dars", "V-B dars"]
