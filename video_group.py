"""🎬 Video Baza yopiq Telegram GURUHida.

Guruh Sozlamalar -> «Video Baza guruhi» orqali ulanadi (bot_section.CHANNEL_KEY). Bot u yerda admin bo'ladi:
  * Bot bo'limiga yuklangan videolar (heshteglar bilan, albom ham) shu guruhga tushadi va saqlanib turadi;
  * guruhda /video (yoki botni @eslash) - bot Video Baza papkalarini tugmalar bilan ko'rsatadi
    (Implantologiya -> Damir Muhammadiyev -> 5-modul), bosilgan dars shu guruhga chiqariladi.
Guruh yopiq, shuning uchun guruh a'zolarining hammasi Video Bazani ko'ra oladi (o'zgartira olmaydi).
Bot admin bo'lgani uchun privacy mode yoqiq bo'lsa ham buyruqlarni oladi; boshqa xabarlarga javob bermaydi.
"""
import re

import database as db
import ideaflow_bot as bot
from ideaflow_bot import escape_html

PAGE = 30
ROOT = "video_base"
ARCHIVE_PREFIX = "🗄"
_TRIGGERS = re.compile(r"^/(video|baza|menu|start|help)(@\w+)?(\s|$)", re.I)


def group_chat():
    import bot_section
    ch = bot_section.video_base_channel()
    return ch if ch and ch.get("type") in ("group", "supergroup") else None


def is_video_group(chat_id) -> bool:
    ch = group_chat()
    return bool(ch and chat_id is not None and int(ch["id"]) == int(chat_id))


def _remember_migration(old_id, new_id):
    """Oddiy guruh supergroup'ga aylansa Telegram guruh ID'sini o'zgartiradi - sozlamani yangilaymiz."""
    import json
    import bot_section
    ch = bot_section.video_base_channel()
    if ch and int(ch["id"]) == int(old_id):
        ch.update(id=int(new_id), type="supergroup")
        db.set_setting(bot_section.CHANNEL_KEY, json.dumps(ch, ensure_ascii=False))


def _visible_groups(item_id):
    return [g for g in bot.item_groups(item_id) if not (g[1] or "").startswith(ARCHIVE_PREFIX)]


def folder_view(folder_id=None, page=0):
    """(matn, inline klaviatura) - papka ichi: ichki papkalar va darslar tugma bo'lib."""
    owner = bot.owner_profile()
    if not owner:
        return "Bot hali ulanmagan.", None
    if folder_id and not db.fetchone("SELECT 1 FROM idea_folders WHERE id = ? AND user_id = ? AND root_type = ?",
                                     (folder_id, owner["id"], ROOT)):
        folder_id = None
    folders = bot.child_folders(owner["id"], ROOT, folder_id, "id, name")
    cond = "AND folder_id = ?" if folder_id else "AND folder_id IS NULL"
    params = (owner["id"], ROOT, folder_id) if folder_id else (owner["id"], ROOT)
    items = db.fetchall(f"SELECT id, title FROM idea_items WHERE user_id = ? AND root_type = ? {cond} "
                        f"ORDER BY title COLLATE NOCASE, created_at", params)
    entries = [("f", f["id"], f"📁 {f['name']}") for f in folders] + [("i", i["id"], f"🎬 {i['title']}") for i in items]
    pages = max(1, -(-len(entries) // PAGE))
    page = min(max(0, page), pages - 1)
    keyboard = []
    for kind, ident, label in entries[page * PAGE:(page + 1) * PAGE]:
        data = f"gv:f:{ident}" if kind == "f" else f"gv:i:{ident}"
        keyboard.append([{"text": label[:60], "callback_data": data}])
    here = folder_id or "root"
    if pages > 1:
        nav = []
        if page > 0:
            nav.append({"text": "◀️", "callback_data": f"gv:f:{here}:{page - 1}"})
        nav.append({"text": f"{page + 1}/{pages}", "callback_data": f"gv:f:{here}:{page}"})
        if page < pages - 1:
            nav.append({"text": "▶️", "callback_data": f"gv:f:{here}:{page + 1}"})
        keyboard.append(nav)
    if items and folder_id:
        keyboard.append([{"text": f"📤 Hammasini chiqarish ({len(items)})", "callback_data": f"gv:a:{folder_id}"}])
    bottom = []
    if folder_id:
        parent = db.fetchone("SELECT parent_folder_id FROM idea_folders WHERE id = ?", (folder_id,))
        bottom.append({"text": "⬅️ Ortga", "callback_data": f"gv:f:{(parent or {}).get('parent_folder_id') or 'root'}"})
        bottom.append({"text": "🏠 Bosh", "callback_data": "gv:f:root"})
    bottom.append({"text": "✖️ Yopish", "callback_data": "gv:x"})
    keyboard.append(bottom)
    path = bot.folder_path(owner["id"], folder_id) if folder_id else ""
    counts = " · ".join(x for x in (f"{len(folders)} papka" if folders else "", f"{len(items)} dars" if items else "") if x)
    text = (f"<b>🎬 Video Baza</b>\n📍 {escape_html('Video Baza' + (' / ' + path if path else ''))}\n"
            f"{counts or '<i>Bo‘sh</i>'}\n\n<i>Papkani yoki darsni tanlang.</i>")
    return text, keyboard


def _caption(item, label, kind, n, total):
    import bot_section
    owner = bot.owner_profile()
    folders = bot_section.folder_names(owner["id"], item["folder_id"]) if owner else []
    return escape_html(bot_section.post_caption(item["title"], label, folders, kind, "", (n, total)))


async def send_group_item(chat_id, item_id, order=None, extra_buttons=True):
    owner = bot.owner_profile()
    item = db.fetchone("SELECT * FROM idea_items WHERE id = ? AND user_id = ? AND root_type = ?",
                       (item_id, (owner or {}).get("id"), ROOT))
    if not item:
        await bot.send_message(chat_id, "❌ Bu dars topilmadi (o‘chirilgan bo‘lishi mumkin).")
        return
    groups = _visible_groups(item_id)
    if not groups:
        await bot.send_message(chat_id, f"🎬 <b>{escape_html(item['title'])}</b>\n<i>Faylsiz element.</i>")
        return
    group = next((g for g in groups if str(g[0]) == str(order)), None) if order is not None else groups[0]
    if not group:
        return
    others = [g for g in groups if g[0] != group[0]] if order is None and extra_buttons else []
    keyboard = [[{"text": (lbl or f"Fayl {o}")[:60], "callback_data": f"gv:g:{item_id}:{o}"}] for o, lbl, _ in others]
    _, label, parts = group
    for n, att in enumerate(parts, start=1):
        kind = att["file_kind"] if att["file_kind"] in ("video", "audio") else "file"
        await bot.send_media(chat_id, att["file_kind"], att["telegram_file_id"],
                             _caption(item, label, kind, n, len(parts)), keyboard if n == len(parts) else None)


LEARNING_PREFIX = "🎓"


async def send_learning(chat_id, item_id):
    """Guruhda: darsning faqat Learning videosi (subtitrsiz asosiy, bo'lmasa subtitrlisi)."""
    item, _ = _owner_item(item_id)
    if not item:
        await bot.send_message(chat_id, "❌ Bu dars topilmadi (o‘chirilgan bo‘lishi mumkin).")
        return
    learning = [g for g in bot.item_groups(item_id) if (g[1] or "").startswith(LEARNING_PREFIX)]
    if not learning:
        await bot.send_message(chat_id, f"🎓 <b>{escape_html(item['title'])}</b>\n<i>Learning videosi hali tayyor emas.</i>")
        return
    await send_group_item(chat_id, item_id, learning[0][0], extra_buttons=False)


def _owner_item(item_id):
    owner = bot.owner_profile()
    return db.fetchone("SELECT * FROM idea_items WHERE id = ? AND user_id = ? AND root_type = ?",
                       (item_id, (owner or {}).get("id"), ROOT)), owner


def lessons_list(folder_id):
    """Botning shaxsiy chati uchun: papkadagi darslar tugma bo'lib."""
    owner = bot.owner_profile()
    cond = "AND folder_id = ?" if folder_id else "AND folder_id IS NULL"
    params = ((owner or {}).get("id"), ROOT) + ((folder_id,) if folder_id else ())
    items = db.fetchall(f"SELECT id, title FROM idea_items WHERE user_id = ? AND root_type = ? {cond} "
                        f"ORDER BY title COLLATE NOCASE, created_at LIMIT 90", params)
    keyboard = [[{"text": f"🎬 {i['title']}"[:60], "callback_data": f"gv:i:{i['id']}"}] for i in items]
    return f"🎬 <b>Darslar</b> ({len(items)}) — darsni tanlang:", keyboard


def lesson_card(item_id):
    """Dars kartasi: barcha videolari, fayllari tugma bo'lib, eng pastida «Serverga jo'natish»."""
    item, owner = _owner_item(item_id)
    if not item:
        return "❌ Bu dars topilmadi (o‘chirilgan bo‘lishi mumkin).", None
    groups = bot.item_groups(item_id)
    visible = [g for g in groups if not (g[1] or "").startswith(ARCHIVE_PREFIX)]
    videos = [g for g in visible if g[2] and g[2][0]["file_kind"] == "video"]
    files = [g for g in visible if g not in videos]
    has_archive = len(visible) != len(groups)

    def btn(g, icon):
        o, label, parts = g
        extra = f" ({len(parts)} qism)" if len(parts) > 1 else ""
        return [{"text": f"{label or icon + ' Video'}{extra}"[:60], "callback_data": f"gv:g:{item_id}:{o}"}]
    keyboard = [btn(g, "🎬") for g in videos]
    if files:
        keyboard += [btn(g, "📄") for g in files]
    if has_archive:
        keyboard.append([{"text": "📥 Serverga jo‘natish (Kutubxonaga)", "callback_data": f"gv:r:{item_id}"}])
    keyboard.append([{"text": "⬅️ Papkaga", "callback_data": f"gv:f:{item['folder_id'] or 'root'}"}])
    path = bot.folder_path(owner["id"], item["folder_id"]) if item["folder_id"] else ""
    text = (f"🎬 <b>{escape_html(item['title'])}</b>\n📍 {escape_html('Video Baza' + (' / ' + path if path else ''))}\n"
            f"🎞 {len(videos)} video · 📄 {len(files)} fayl\n\n<i>Kerakli video yoki faylni bosing.</i>"
            + ("\n<i>«Serverga jo‘natish» — dars Kutubxonaga avvalgi holatida qaytadi.</i>" if has_archive else ""))
    return text, keyboard


def _allowed(cb, chat) -> bool:
    if is_video_group(chat.get("id")):
        return True
    return chat.get("type") == "private" and bool(bot.resolve_profile(cb.get("from"), chat.get("id")))


async def handle_update(update) -> bool:
    """Video Baza guruhiga tegishli yangilanish bo'lsa - shu yerda ishlanadi (True)."""
    cb = update.get("callback_query")
    if cb:
        data = str(cb.get("data") or "")
        if not data.startswith("gv:"):
            return False
        message = cb.get("message") or {}
        chat = message.get("chat") or {}
        chat_id = chat.get("id")
        if not _allowed(cb, chat):
            bot._spawn(bot.answer_callback(cb["id"], "Ruxsat yo'q yoki guruh Video Baza sifatida ulanmagan"))
            return True
        bot._spawn(bot.answer_callback(cb["id"]))
        parts = data.split(":")
        action = parts[1] if len(parts) > 1 else ""
        if action == "f":
            folder = None if len(parts) < 3 or parts[2] == "root" else parts[2]
            page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
            text, keyboard = folder_view(folder, page)
            await bot.edit_message_text(chat_id, message.get("message_id"), text, keyboard)
        elif action == "i" and len(parts) > 2:
            if is_video_group(chat_id):  # guruhda - faqat Learning video
                await send_learning(chat_id, parts[2])
            else:  # botning o'zida - to'liq dars kartasi
                text, keyboard = lesson_card(parts[2])
                await bot.send_message(chat_id, text, keyboard)
        elif action == "r" and len(parts) > 2:
            import bot_section
            item, owner = _owner_item(parts[2])
            if not item:
                await bot.send_message(chat_id, "❌ Bu dars topilmadi.")
            else:
                error = bot_section.start_restore(item["id"], owner["id"], notify_chat=chat_id)
                await bot.send_message(chat_id, escape_html(f"❌ {error}") if error else
                                       f"⏳ «{escape_html(item['title'])}» serverga jo‘natilmoqda — tayyor bo‘lgach shu yerda aytaman.")
        elif action == "g" and len(parts) > 3:
            await send_group_item(chat_id, parts[2], parts[3])
        elif action == "a" and len(parts) > 2:
            owner = bot.owner_profile()
            for it in db.fetchall("SELECT id FROM idea_items WHERE user_id = ? AND root_type = ? AND folder_id = ? "
                                  "ORDER BY title COLLATE NOCASE, created_at", ((owner or {}).get("id"), ROOT, parts[2])):
                await (send_learning(chat_id, it["id"]) if is_video_group(chat_id) else send_group_item(chat_id, it["id"]))
        elif action == "x":
            await bot.delete_message(chat_id, message.get("message_id"))
        return True

    msg = update.get("message") or update.get("edited_message")
    if not msg:
        return False
    chat = msg.get("chat") or {}
    if chat.get("type") not in ("group", "supergroup"):
        return False
    if msg.get("migrate_to_chat_id"):
        _remember_migration(chat["id"], msg["migrate_to_chat_id"])
        return True
    if not is_video_group(chat["id"]):
        return True  # boshqa guruhlarda bot jim turadi
    text = (msg.get("text") or "").strip()
    username = (db.get_setting(bot.BOT_USERNAME_KEY, "") or "").lstrip("@").lower()
    mentioned = bool(username) and f"@{username}" in text.lower()
    if _TRIGGERS.match(text) or mentioned or text.lower() in ("video", "video baza", "🎬"):
        view, keyboard = folder_view(None)
        await bot.send_message(chat["id"], view, keyboard)
    return True
