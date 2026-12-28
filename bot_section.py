"""Saytdagi "Bot" bo'limi - Telegram botdagi 🎬 Video Baza bilan BITTA ma'lumot.

Papka va videolar idea_folders / idea_items jadvallarida (root_type='video_base')
saqlanadi - bot ham, sayt ham shu jadvallarni o'qib-yozadi, shuning uchun biri
o'zgarsa ikkinchisida darhol ko'rinadi. Videoning o'zi Telegram'da saqlanadi
(bot egasining chatiga yuboriladi, file_id yoziladi), serverda faqat havolasi
qoladi; saytda ko'rish uchun mahalliy Bot API server orqali qaytarib olinadi.
"""
import asyncio
import json
import os
import re
import shutil
import traceback
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import quote

import httpx
from fastapi import APIRouter, Form, HTTPException, Request
from fastapi.responses import StreamingResponse
from starlette.background import BackgroundTask

import database as db
import ideaflow_bot
import project_archive
import transcription
from storage import IDEA_BOT_TOKEN, LOCAL_BOT_API_URL, SPLIT_DIR

router = APIRouter(prefix="/api/bot")

ROOT = "video_base"
# Mahalliy Bot API server getFile vaqtida katta faylni Telegram'dan yuklab oladi.
GET_FILE_TIMEOUT = 2 * 60 * 60
UPLOAD_TIMEOUT = 30 * 60
VARIANTS = {
    "final": ("final_video_path", ""),
    "subtitled": ("subtitled_video_path", " [subtitrli]"),
    "original": ("path", " (asl)"),
}


PROVIDER_NAMES = {"aisha": "Aisha", "openai": "OpenAI"}
RESULT_LABELS = [  # Kutubxona natijalari (results.kind) - tartibi bilan
    ("srt", "📄 Ruscha matn (SRT)"),
    ("txt", "📄 Ruscha matn (TXT)"),
    ("srt_uz", "📄 O'zbekcha tarjima (SRT)"),
    ("srt_uz_final", "📄 O'zbekcha SRT (yakuniy videoga mos)"),
    ("srt_ru_learning_final", "📄 Ruscha o'rganish SRT"),
]


def project_files(v: dict) -> list:
    """Kutubxona loyihasining Telegram'ga yuboriladigan barcha fayllari: videolar,
    SRT/TXT matnlar va dublyaj audiolari. Pullik bosqichlar (transkripsiya, tarjima,
    TTS) natijasi shu yerda saqlanadi - videoni qayta pulsiz yig'ish mumkin bo'ladi.
    Birinchisi (asl video) botda asosiy bo'lib chiqadi, qolganlari tugma bo'ladi."""
    files, seen = [], set()

    def add(label, path, kind):
        if path and str(path) not in seen and Path(path).exists():
            seen.add(str(path))
            files.append({"label": label, "kind": kind, "path": str(path)})

    vid = v["id"]
    tracks = db.fetchall("SELECT * FROM audio_tracks WHERE video_id = ? ORDER BY rowid", (vid,))
    learning = db.fetchone("SELECT * FROM learning_tracks WHERE video_id = ?", (vid,))
    results = {}
    for r in db.fetchall("SELECT kind, path FROM results WHERE video_id = ? ORDER BY created_at", (vid,)):
        results[r["kind"]] = r["path"]

    add("🎬 Ruscha video (asl)", v["path"], "video")
    add("🇺🇿 O'zbekcha video", v["final_video_path"], "video")
    add("🇺🇿 O'zbekcha video, subtitrli", v["subtitled_video_path"], "video")
    for t in tracks:
        name = PROVIDER_NAMES.get(t["provider"], t["provider"])
        add(f"🇺🇿 O'zbekcha video ({name})", t["final_video_path"], "video")
        add(f"🇺🇿 O'zbekcha video ({name}), subtitrli", t["subtitled_video_path"], "video")
    if learning:
        add("🎓 Learning video (ruscha o'rganish)", learning["export_video_path"] or learning["final_video_path"], "video")
        add("🎓 Learning video, subtitrli", learning["subtitled_video_path"], "video")
    for kind, label in RESULT_LABELS:
        add(label, results.get(kind), "file")
        if kind == "srt_uz_final":
            for t in tracks:
                add(f"📄 O'zbekcha SRT ({PROVIDER_NAMES.get(t['provider'], t['provider'])})",
                    results.get(f"srt_uz_final_{t['provider']}"), "file")
    if learning:
        add("📄 Ruscha o'rganish SRT (manba)", learning["srt_path"], "file")
    add("🎵 O'zbekcha dublyaj audio", v.get("audio_path"), "audio")
    for t in tracks:
        add(f"🎵 Dublyaj audio ({PROVIDER_NAMES.get(t['provider'], t['provider'])})", t["audio_path"], "audio")
    if learning:
        add("🎵 Ruscha o'rganish audiosi", learning["audio_path"], "audio")
    for order, f in enumerate(files):
        f["order"] = order
    return files


def _bot_url(method: str) -> str:
    return f"{LOCAL_BOT_API_URL.rstrip('/')}/bot{IDEA_BOT_TOKEN}/{method}"


def _owner() -> dict:
    owner = ideaflow_bot.owner_profile()
    if not owner:
        raise HTTPException(409, "Bot hali ulanmagan: avval Telegram'da botga /start yozing.")
    return owner


# ------------------------------------------------------------------ Video Baza kanali
# Yuklangan videolar egasining shaxsiy chatiga emas, uning yopiq Telegram kanaliga yuboriladi (bot u yerda
# admin). Server yoki bot ishlamay qolsa ham videolar kanalda turaveradi. Kanal tanlanmagan bo'lsa -
# avvalgidek shaxsiy chat.
CHANNEL_KEY = "video_base_channel"          # {"id": -100..., "title": "...", "type": "channel"}
SEEN_KEY = "video_base_channels_seen"       # bot admin qilingan kanal/guruhlar (Sozlamalarda tanlash uchun)


def _json_setting(key, default):
    try:
        return json.loads(db.get_setting(key) or "") or default
    except ValueError:
        return default


def video_base_channel():
    ch = _json_setting(CHANNEL_KEY, None)
    return ch if isinstance(ch, dict) and ch.get("id") else None


def target_chat_id(owner: dict):
    ch = video_base_channel()
    return int(ch["id"]) if ch else owner["telegram_chat_id"]


def remember_chat_membership(upd: dict):
    chat = upd.get("chat") or {}
    if chat.get("type") not in ("channel", "supergroup", "group"):
        return
    new = upd.get("new_chat_member") or {}
    seen = [c for c in _json_setting(SEEN_KEY, []) if c.get("id") != chat.get("id")]
    if new.get("status") == "administrator":
        seen.insert(0, {"id": chat["id"], "title": chat.get("title") or str(chat["id"]), "type": chat["type"],
                        "can_post": bool(new.get("can_post_messages", chat["type"] != "channel")), "at": db.now()})
    db.set_setting(SEEN_KEY, json.dumps(seen[:10], ensure_ascii=False))


async def _tg(client, method: str, **params) -> dict:
    resp = await client.post(_bot_url(method), data=params)
    try:
        data = resp.json()
    except ValueError:
        data = {}
    if not data.get("ok"):
        raise HTTPException(400, f"Telegram: {data.get('description') or resp.text[:200]}")
    return data["result"]


def _parse_chat_ref(raw: str) -> str:
    raw = (raw or "").strip()
    m = re.match(r"^(?:https?://)?t(?:elegram)?\.me/(?:c/(\d+)|([A-Za-z0-9_]{4,}))", raw)
    if m:
        return f"-100{m.group(1)}" if m.group(1) else "@" + m.group(2)
    if re.fullmatch(r"-?\d{5,}", raw):
        return raw if raw.startswith("-") else f"-100{raw}"
    if re.fullmatch(r"@?[A-Za-z0-9_]{4,}", raw):
        return raw if raw.startswith("@") else "@" + raw
    raise HTTPException(400, "Kanal ID (-100...), @nomi yoki t.me havolasini kiriting.")


@router.get("/channel")
def get_channel():
    seen = _json_setting(SEEN_KEY, [])
    return {"channel": video_base_channel(), "seen": seen, "configured": bool(IDEA_BOT_TOKEN)}


@router.post("/channel")
async def set_channel(chat: str = Form(...)):
    """Kanalni tekshiradi (bot admin va xabar yubora oladimi), sinov xabari yuboradi va saqlaydi."""
    if not IDEA_BOT_TOKEN:
        raise HTTPException(400, "Bot sozlanmagan (IDEA_BOT_TOKEN).")
    ref = _parse_chat_ref(chat)
    async with httpx.AsyncClient(timeout=30) as client:
        info = await _tg(client, "getChat", chat_id=ref)
        if info.get("type") not in ("channel", "supergroup", "group"):
            raise HTTPException(400, "Bu kanal yoki guruh emas.")
        me = await _tg(client, "getMe")
        member = await _tg(client, "getChatMember", chat_id=info["id"], user_id=me["id"])
        if member.get("status") not in ("administrator", "creator"):
            raise HTTPException(400, f"Bot «{info.get('title')}» da admin emas. Guruh (kanal) sozlamalarida botni admin qiling.")
        if info["type"] == "channel" and not member.get("can_post_messages"):
            raise HTTPException(400, "Botda «Xabar joylash» (Post messages) huquqi yo'q - kanal admin sozlamasida yoqing.")
        if info["type"] == "channel":
            text = "✅ Darslik Studiyasi: 🎬 Video Baza shu kanalga ulandi. Bundan keyin yuklangan videolar shu yerga tushadi."
        else:
            text = ("✅ Darslik Studiyasi: 🎬 Video Baza shu guruhga ulandi. Bundan keyin yuklangan videolar shu yerga "
                    "tushadi.\n\nPapkalarni ko'rish va darsni chiqarish uchun /video yozing.")
            try:  # guruhda "/" bosilganda /video buyrug'i ko'rinib tursin
                await _tg(client, "setMyCommands", scope=json.dumps({"type": "chat", "chat_id": info["id"]}),
                          commands=json.dumps([{"command": "video", "description": "🎬 Video Baza papkalari"}]))
            except HTTPException:
                pass
        await _tg(client, "sendMessage", chat_id=info["id"], text=text)
    ch = {"id": info["id"], "title": info.get("title") or str(info["id"]), "type": info["type"]}
    db.set_setting(CHANNEL_KEY, json.dumps(ch, ensure_ascii=False))
    return {"ok": True, "channel": ch}


@router.delete("/channel")
def clear_channel():
    db.set_setting(CHANNEL_KEY, "")
    return {"ok": True, "channel": None}


# ------------------------------------------------------------------ post yozuvi va heshteglar
KIND_TAGS = {"video": "#video", "audio": "#audio", "file": "#fayl"}
_APOSTROPHES = re.compile(r"[ʻʼ’‘'`´]")
_NON_TAG = re.compile(r"[^\w]+", re.UNICODE)


def hashtag(text: str) -> str:
    """'Damir Muhammadiyev' -> '#Damir_Muhammadiyev', "O'zbekcha" -> '#Ozbekcha', '5-modul' -> '#5_modul'.
    Telegram heshtegida faqat harf, raqam va _ bo'ladi; faqat raqamdan iborat teg ishlamaydi."""
    t = _NON_TAG.sub("_", _APOSTROPHES.sub("", text or "")).strip("_")
    t = re.sub(r"_+", "_", t)[:40].strip("_")
    if not t or t.isdigit():
        return ""
    return "#" + t


def folder_names(owner_id, folder_id) -> list:
    path = ideaflow_bot.folder_path(owner_id, folder_id) if folder_id else ""
    return [] if not path or path == "Ildiz" else path.split(" / ")


def post_caption(title: str, label: str, folders: list, kind: str, item_tag: str, part: tuple = None) -> str:
    """Kanal posti tagidagi yozuv. Kanalda qidirish uchun:
        🎬 Nomi — O'zbekcha video — 1/3-qism
        📍 Video Baza / Implantologiya / Damir Muhammadiyev / 5-modul
        #Implantologiya #Damir_Muhammadiyev #5_modul #video #dars_ab12cd
    Papka teglari - papka bo'yicha; tur tegi (#video/#audio/#fayl); #dars_... - bitta darsning hamma
    qismlari va fayllari (video, SRT, audio) birga topiladi."""
    head = title + (f" — {label}" if label else "")
    if part and part[1] > 1:
        head += f" — {part[0]}/{part[1]}-qism"
    tags = []
    for t in [hashtag(f) for f in folders] + [KIND_TAGS.get(kind, ""), item_tag]:
        if t and t not in tags:
            tags.append(t)
    location = "📍 Video Baza" + "".join(f" / {f}" for f in folders)
    tail = f"\n{location}\n{' '.join(tags)}"
    room = 1000 - len(tail) - 3
    if len(head) > room:
        head = head[:max(20, room - 1)] + "…"
    return (f"🎬 {head}{tail}")[:1024]


def _folder(owner: dict, folder_id: str) -> dict:
    f = db.fetchone("SELECT * FROM idea_folders WHERE id = ? AND user_id = ? AND root_type = ?",
                    (folder_id, owner["id"], ROOT))
    if not f:
        raise HTTPException(404, "Papka topilmadi.")
    return f


def _item(owner: dict, item_id: str) -> dict:
    it = db.fetchone("SELECT * FROM idea_items WHERE id = ? AND user_id = ? AND root_type = ?",
                     (item_id, owner["id"], ROOT))
    if not it:
        raise HTTPException(404, "Video topilmadi.")
    return it


def _parts(item_id: str) -> list:
    return db.fetchall("SELECT telegram_file_id, file_kind, file_name, file_size FROM idea_attachments "
                       "WHERE related_type = 'item' AND related_id = ? AND telegram_file_id IS NOT NULL "
                       "ORDER BY COALESCE(group_order, 0), rowid", (item_id,))


def _subtree_items(owner_id: str, folder_id: str) -> list:
    ids = _descendants(owner_id, folder_id) | {folder_id}
    return [r["id"] for r in db.fetchall("SELECT id, folder_id FROM idea_items WHERE user_id = ? AND root_type = ?",
                                         (owner_id, ROOT)) if r["folder_id"] in ids]


def _descendants(owner_id: str, folder_id: str) -> set:
    rows = db.fetchall("SELECT id, parent_folder_id FROM idea_folders WHERE user_id = ? AND root_type = ?",
                       (owner_id, ROOT))
    found = {folder_id}
    changed = True
    while changed:
        changed = False
        for r in rows:
            if r["id"] not in found and r["parent_folder_id"] in found:
                found.add(r["id"])
                changed = True
    return found


# ------------------------------------------------------------------ ko'rish

@router.get("/tree")
def bot_tree():
    owner = ideaflow_bot.owner_profile()
    uploads = db.fetchall(
        "SELECT id, original_name, bot_upload_status, bot_upload_error, bot_upload_progress, "
        "bot_upload_folder_id, bot_upload_title, 'library' AS source FROM videos "
        "WHERE bot_upload_status IN ('uploading', 'error') ORDER BY updated_at DESC")
    uploads += db.fetchall(
        "SELECT id, original_name, bot_upload_status, bot_upload_error, bot_upload_progress, "
        "bot_upload_folder_id, bot_upload_title, 'cloud' AS source FROM cloud_files "
        "WHERE bot_upload_status IN ('uploading', 'error') ORDER BY created_at DESC")
    if not owner:
        return {"linked": False, "folders": [], "items": [], "uploads": uploads, "bot_username": ""}
    folders = db.fetchall("SELECT id, name, parent_folder_id FROM idea_folders WHERE user_id = ? AND root_type = ? "
                          "ORDER BY sort_order, created_at", (owner["id"], ROOT))
    items = db.fetchall("SELECT id, title, folder_id, type, url, created_at FROM idea_items "
                        "WHERE user_id = ? AND root_type = ? ORDER BY created_at DESC", (owner["id"], ROOT))
    parts = {}
    for a in db.fetchall(
            "SELECT a.related_id, a.file_kind, a.file_name, a.file_size, a.group_label, "
            "COALESCE(a.group_order, 0) AS group_order FROM idea_attachments a "
            "JOIN idea_items i ON i.id = a.related_id WHERE i.user_id = ? AND i.root_type = ? "
            "AND a.related_type = 'item' AND a.telegram_file_id IS NOT NULL "
            "ORDER BY COALESCE(a.group_order, 0), a.rowid", (owner["id"], ROOT)):
        parts.setdefault(a["related_id"], []).append(
            {"file_kind": a["file_kind"], "file_name": a["file_name"], "file_size": a["file_size"],
             "group_label": a["group_label"], "group_order": a["group_order"]})
    archived = {r["related_id"] for r in db.fetchall(
        "SELECT DISTINCT related_id FROM idea_attachments WHERE related_type = 'item' AND group_label = ?",
        (project_archive.ARCHIVE_LABEL,))}
    for it in items:
        it["parts"] = parts.get(it["id"], [])
        it["has_archive"] = it["id"] in archived
        it["restore"] = RESTORE_STATE.get(it["id"])
    return {"linked": True, "folders": folders, "items": items, "uploads": uploads,
            "bot_username": db.get_setting(ideaflow_bot.BOT_USERNAME_KEY, "") or ""}


# ------------------------------------------------------------------ papkalar

@router.post("/folders")
def create_folder(name: str = Form(...), parent_id: str = Form("")):
    owner = _owner()
    name = name.strip()[:80]
    if not name:
        raise HTTPException(400, "Papka nomini kiriting.")
    if parent_id:
        _folder(owner, parent_id)
    now = db.now()
    folder_id = db.new_id()
    db.execute("INSERT INTO idea_folders (id, user_id, parent_folder_id, root_type, name, created_at, updated_at) "
               "VALUES (?, ?, ?, ?, ?, ?, ?)", (folder_id, owner["id"], parent_id or None, ROOT, name, now, now))
    return {"id": folder_id}


@router.post("/folders/{folder_id}/rename")
async def rename_folder(folder_id: str, name: str = Form(...)):
    owner = _owner()
    _folder(owner, folder_id)
    name = name.strip()[:80]
    if not name:
        raise HTTPException(400, "Papka nomini kiriting.")
    db.execute("UPDATE idea_folders SET name = ?, updated_at = ? WHERE id = ?", (name, db.now(), folder_id))
    _spawn(retag_items(_subtree_items(owner["id"], folder_id)))
    return {"ok": True}


@router.post("/folders/{folder_id}/move")
async def move_folder(folder_id: str, parent_id: str = Form("")):
    owner = _owner()
    _folder(owner, folder_id)
    if parent_id:
        _folder(owner, parent_id)
        if parent_id in _descendants(owner["id"], folder_id):
            raise HTTPException(400, "Papkani o'zining ichiga ko'chirib bo'lmaydi.")
    db.execute("UPDATE idea_folders SET parent_folder_id = ?, updated_at = ? WHERE id = ?",
               (parent_id or None, db.now(), folder_id))
    _spawn(retag_items(_subtree_items(owner["id"], folder_id)))
    return {"ok": True}


@router.delete("/folders/{folder_id}")
def delete_folder(folder_id: str):
    owner = _owner()
    _folder(owner, folder_id)
    if db.fetchone("SELECT 1 FROM idea_folders WHERE parent_folder_id = ? LIMIT 1", (folder_id,)):
        raise HTTPException(409, "Avval ichki papkalarni o'chiring.")
    # Botdagi kabi: ichidagi videolar o'chmaydi, asosiy bo'limga chiqadi.
    db.execute("UPDATE idea_items SET folder_id = NULL WHERE folder_id = ? AND user_id = ?", (folder_id, owner["id"]))
    db.execute("DELETE FROM idea_folders WHERE id = ?", (folder_id,))
    return {"ok": True}


# ------------------------------------------------------------------ videolar

@router.post("/items/{item_id}/move")
async def move_item(item_id: str, folder_id: str = Form("")):
    owner = _owner()
    _item(owner, item_id)
    if folder_id:
        _folder(owner, folder_id)
    db.execute("UPDATE idea_items SET folder_id = ?, updated_at = ? WHERE id = ?",
               (folder_id or None, db.now(), item_id))
    _spawn(retag_item(item_id))
    return {"ok": True}


@router.post("/items/{item_id}/rename")
async def rename_item(item_id: str, title: str = Form(...)):
    owner = _owner()
    _item(owner, item_id)
    title = title.strip()[:200]
    if not title:
        raise HTTPException(400, "Nomini kiriting.")
    db.execute("UPDATE idea_items SET title = ?, updated_at = ? WHERE id = ?", (title, db.now(), item_id))
    _spawn(retag_item(item_id))
    return {"ok": True}


@router.delete("/items/{item_id}")
def delete_item(item_id: str):
    owner = _owner()
    _item(owner, item_id)
    db.execute("DELETE FROM idea_attachments WHERE related_type = 'item' AND related_id = ?", (item_id,))
    db.execute("DELETE FROM idea_items WHERE id = ?", (item_id,))
    return {"ok": True}


@router.get("/items/{item_id}/stream")
async def stream_item(item_id: str, request: Request, part: int = 1, download: bool = False):
    """Faylni Telegram'dan (mahalliy Bot API server orqali) qaytarib olib ko'rsatadi.
    part - elementning barcha fayllari orasidagi tartib raqami (1 dan); download=1 -
    yuklab olish (SRT, audio)."""
    owner = _owner()
    _item(owner, item_id)
    parts = _parts(item_id)
    if not 1 <= part <= len(parts):
        raise HTTPException(404, "Video qismi topilmadi.")
    att = parts[part - 1]
    media_type = {"video": "video/mp4", "audio": "audio/mpeg"}.get(att["file_kind"], "application/octet-stream")
    disposition = {}
    if download:
        name = att["file_name"] or f"fayl_{part}"
        fallback = name.encode("ascii", "replace").decode().replace('"', "_")
        disposition = {"Content-Disposition": f"attachment; filename=\"{fallback}\"; filename*=UTF-8''{quote(name)}"}

    async with httpx.AsyncClient(timeout=GET_FILE_TIMEOUT) as client:
        resp = await client.post(_bot_url("getFile"), data={"file_id": att["telegram_file_id"]})
    data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
    if not data.get("ok"):
        raise HTTPException(502, f"Telegram'dan videoni olib bo'lmadi: {data.get('description') or resp.text[:200]}")
    file_path = data["result"]["file_path"]

    # Mahalliy (--local) Bot API server faylni shu serverga yuklab, mutlaq yo'lini qaytaradi.
    source = Path(file_path)
    if source.is_absolute() and source.is_file() and os.access(source, os.R_OK):
        import app
        response = app.range_file_response(request, source, media_type)
        response.headers.update(disposition)
        return response

    client = httpx.AsyncClient(timeout=None)
    headers = {"Range": request.headers["range"]} if "range" in request.headers else {}
    upstream = await client.send(
        client.build_request("GET", f"{LOCAL_BOT_API_URL.rstrip('/')}/file/bot{IDEA_BOT_TOKEN}/{file_path}",
                             headers=headers), stream=True)
    if upstream.status_code >= 400:
        await upstream.aclose()
        await client.aclose()
        raise HTTPException(502, f"Telegram'dan videoni olib bo'lmadi (HTTP {upstream.status_code}).")

    async def close():
        await upstream.aclose()
        await client.aclose()

    passthrough = {k: upstream.headers[k] for k in ("content-length", "content-range", "accept-ranges")
                   if k in upstream.headers}
    passthrough.update(disposition)
    return StreamingResponse(upstream.aiter_bytes(), status_code=upstream.status_code, headers=passthrough,
                             media_type=media_type, background=BackgroundTask(close))


# ------------------------------------------------------------------ Kutubxonadan yuklash

@router.post("/upload")
async def upload_from_library(video_id: str = Form(...), variant: str = Form("final"), folder_id: str = Form(""),
                              remove_from_library: bool = Form(True)):
    owner = _owner()
    if not IDEA_BOT_TOKEN:
        raise HTTPException(400, "Bot sozlanmagan (IDEA_BOT_TOKEN).")
    v = db.fetchone("SELECT * FROM videos WHERE id = ?", (video_id,))
    if not v:
        raise HTTPException(404, "Video topilmadi.")
    if v["bot_upload_status"] == "uploading":
        raise HTTPException(409, "Bu video hozir botga yuklanmoqda.")
    parts = None
    if v["kind"] == "split_only":
        # "Video bo'lish"dagi video: tayyor qismlar bo'lsa - qayta bo'linmaydi.
        import app
        if v["split_status"] in ("splitting", "restoring") or v["telegram_send_status"] == "sending":
            raise HTTPException(409, "Video hozir qayta ishlanmoqda - tugashini kuting.")
        path, suffix = v["path"], ""
        parts = app._ready_split_parts(v) or None
        if not parts and not (path and Path(path).exists()):
            raise HTTPException(400, "Video fayli serverda topilmadi.")
    elif variant == "project":
        groups = project_files(v)
        if not groups:
            raise HTTPException(400, "Loyihada yuboriladigan fayl topilmadi.")
        if folder_id:
            _folder(owner, folder_id)
        title = Path(v["original_name"] or "video").stem[:200]
        _start_upload("videos", video_id, groups, title, folder_id or None, remove_from_library, owner)
        return {"ok": True, "files": len(groups)}
    else:
        if variant not in VARIANTS:
            raise HTTPException(400, "Noto'g'ri variant.")
        column, suffix = VARIANTS[variant]
        path = v[column]
        if not path or not Path(path).exists():
            raise HTTPException(400, "Bu variant uchun video fayli serverda yo'q.")
    if folder_id:
        _folder(owner, folder_id)

    title = (Path(v["original_name"] or "video").stem + suffix)[:200]
    _start_upload("videos", video_id, [{"label": None, "kind": "video", "path": path, "parts": parts, "order": 0}],
                  title, folder_id or None, remove_from_library, owner)
    return {"ok": True}


@router.post("/upload-cloud")
async def upload_from_cloud(cloud_file_id: str = Form(...), folder_id: str = Form(""),
                            remove_from_library: bool = Form(True)):
    """Bulutdagi videoni Video Bazaga yuklaydi (Kutubxonaga o'tkazmasdan)."""
    owner = _owner()
    if not IDEA_BOT_TOKEN:
        raise HTTPException(400, "Bot sozlanmagan (IDEA_BOT_TOKEN).")
    f = db.fetchone("SELECT * FROM cloud_files WHERE id = ? AND kind = 'video'", (cloud_file_id,))
    if not f or not Path(f["path"]).exists():
        raise HTTPException(404, "Bulutda bunday video topilmadi.")
    if f["bot_upload_status"] == "uploading":
        raise HTTPException(409, "Bu video hozir botga yuklanmoqda.")
    if folder_id:
        _folder(owner, folder_id)
    title = Path(f["original_name"] or "video").stem[:200]
    _start_upload("cloud_files", cloud_file_id, [{"label": None, "kind": "video", "path": f["path"], "order": 0}],
                  title, folder_id or None, remove_from_library, owner)
    return {"ok": True}


def _start_upload(table, record_id, groups, title, folder_id, remove_after, owner, item_id=None, archive=None):
    db.execute(f"UPDATE {table} SET bot_upload_status = 'uploading', bot_upload_error = NULL, "
               f"bot_upload_progress = '', bot_upload_folder_id = ?, bot_upload_title = ? WHERE id = ?",
               (folder_id, title, record_id))
    if archive is None:  # butun loyiha yoki serverdan o'chirish - tiklash arxivi ham yuboriladi
        archive = table == "videos" and (remove_after or any(g.get("label") for g in groups))
    asyncio.create_task(_upload_job(record_id, groups, title, folder_id, remove_after,
                                    owner["id"], target_chat_id(owner), table, item_id, archive))


SEND_METHODS = {  # fayl turi -> (Bot API metodi, maydon nomi, MIME)
    "video": ("sendVideo", "video", "video/mp4"),
    "audio": ("sendAudio", "audio", "audio/mpeg"),
    "file": ("sendDocument", "document", "application/octet-stream"),
}


async def _upload_job(record_id, groups, title, folder_id, remove_from_library, owner_id, chat_id, table="videos",
                      item_id=None, archive=False):
    """groups: [{label, kind, path, order, parts?}] - har bir guruh bitta fayl
    (1.9 GB'dan katta video bir necha qism bo'ladi). Bitta oddiy video uchun
    label=None. table: "videos" (Kutubxona / Video bo'lish) yoki "cloud_files" (Bulut)."""
    import app
    split_root = SPLIT_DIR / f"bot_{record_id}"
    log = (lambda text: db.log_line(record_id, text)) if table == "videos" else (lambda text: None)
    try:
        # Avval katta videolarni qismlarga bo'lamiz - jami fayllar soni ma'lum bo'ladi.
        for g in groups:
            if g.get("parts"):
                continue
            if g["kind"] == "video":
                async with app._SPLIT_LOCK:
                    out = split_root / f"g{g['order']}"
                    shutil.rmtree(out, ignore_errors=True)
                    g["parts"] = await asyncio.get_event_loop().run_in_executor(
                        None, transcription.split_video_by_size, Path(g["path"]), out)
            else:
                g["parts"] = [Path(g["path"])]
        total = sum(len(g["parts"]) for g in groups)
        location = "🎬 Video Baza / " + ideaflow_bot.folder_path(owner_id, folder_id)
        folders = folder_names(owner_id, folder_id)
        item_tag = "#dars_" + re.sub(r"[^0-9a-z]", "", str(record_id).lower())[:6]
        uploaded, done = [], 0
        async with httpx.AsyncClient(timeout=UPLOAD_TIMEOUT) as client:
            for g in groups:
                method, field, mime = SEND_METHODS[g["kind"]]
                n_parts = len(g["parts"])
                source = Path(g["path"])
                for i, part in enumerate(g["parts"], start=1):
                    db.execute(f"UPDATE {table} SET bot_upload_progress = ? WHERE id = ?",
                               (f"{done}/{total}", record_id))
                    if g["label"] is None:
                        base = title
                    elif g["kind"] == "file":
                        base = source.stem  # SRT/TXT o'z nomi bilan (Dars.uz.srt)
                    else:  # "Dars 5 — O'zbekcha video.mp4"
                        clean_label = re.sub(r"^[^\w]+", "", g["label"]).strip()
                        base = f"{title} — {clean_label}"
                    ext = source.suffix or ".mp4"
                    filename = f"{base}_{i:02d}{ext}" if n_parts > 1 else f"{base}{ext}"
                    body = {"chat_id": chat_id,
                            "caption": post_caption(title, g["label"], folders, g["kind"], item_tag, (i, n_parts))}
                    thumb = None
                    if g["kind"] == "video":
                        body["supports_streaming"] = "true"
                        # O'lcham va thumbnail berilmasa Telegram videoni kvadrat ko'rsatadi.
                        extra, thumb = await asyncio.get_event_loop().run_in_executor(
                            None, transcription.telegram_video_fields, Path(part), transcription.TELEGRAM_THUMB_DIR)
                        body.update(extra)
                    with ExitStack() as stack:
                        files = {field: (filename, stack.enter_context(open(part, "rb")), mime)}
                        if thumb:
                            files["thumbnail"] = ("thumb.jpg", stack.enter_context(open(thumb, "rb")), "image/jpeg")
                        resp = await client.post(_bot_url(method), data=body, files=files)
                    if thumb:
                        thumb.unlink(missing_ok=True)
                    try:
                        data = resp.json()
                    except ValueError:
                        data = {}
                    message = data.get("result") or {}
                    media = message.get(field) or message.get("document")
                    if not data.get("ok") or not media:
                        hint = ""
                        if video_base_channel() and re.search(r"chat not found|not enough rights|have no rights|"
                                                              r"bot is not a member|kicked", resp.text, re.I):
                            hint = (" — bot Video Baza guruhida (kanalida) admin emas yoki huquqi yo'q. Sozlamalar -> "
                                    "Video Baza guruhi bo'limida tekshiring.")
                        raise RuntimeError(f"Telegram xatosi ({filename}): {resp.text[:300]}{hint}")
                    kind = g["kind"] if message.get(field) and g["kind"] != "file" else "file"
                    uploaded.append((g, media["file_id"], kind, filename, Path(part).stat().st_size,
                                     message.get("message_id")))
                    done += 1

        if folder_id and not db.fetchone("SELECT 1 FROM idea_folders WHERE id = ?", (folder_id,)):
            folder_id = None  # yuklash davomida papka botda o'chirilgan bo'lsa
        now = db.now()
        if not (item_id and db.fetchone("SELECT 1 FROM idea_items WHERE id = ?", (item_id,))):
            item_id = db.new_id()
            db.execute("INSERT INTO idea_items (id, user_id, folder_id, root_type, type, title, created_at, updated_at) "
                       "VALUES (?, ?, ?, ?, 'video', ?, ?, ?)", (item_id, owner_id, folder_id, ROOT, title, now, now))
        for g, file_id, kind, filename, size, msg_id in uploaded:
            db.execute("INSERT INTO idea_attachments (id, user_id, related_type, related_id, file_kind, file_name, "
                       "file_size, telegram_file_id, group_label, group_order, created_at, tg_chat_id, tg_message_id, tg_tag, "
                       "src_path, src_size) VALUES (?, ?, 'item', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                       (db.new_id(), owner_id, item_id, kind, filename, size, file_id, g["label"], g["order"], now,
                        str(chat_id), msg_id, item_tag, str(Path(g["path"]).resolve()), _size(g["path"])))
        deleted = None
        if table == "videos" and (archive or remove_from_library):
            db.execute("UPDATE videos SET bot_upload_progress = ?, bot_item_id = ? WHERE id = ?",
                       ("tiklash arxivi", item_id, record_id))
            v = db.fetchone("SELECT * FROM videos WHERE id = ?", (record_id,))
            if v and await refresh_archive(v, item_id, owner_id, chat_id, title, folders, item_tag) and remove_from_library:
                deleted = v
        if table == "videos":
            db.execute("UPDATE videos SET bot_upload_status = 'done', bot_upload_progress = ?, bot_item_id = ? "
                       "WHERE id = ?", (f"{total}/{total}", item_id, record_id))
        else:
            db.execute("UPDATE cloud_files SET bot_upload_status = 'done', bot_upload_progress = ? WHERE id = ?",
                       (f"{total}/{total}", record_id))
        log(f"Botdagi Video Bazaga yuklandi ({len(groups)} fayl, {total} xabar): {location}")
        if table == "videos" and deleted:
            app.delete_video_completely(deleted)
        elif table == "videos" and (db.fetchone("SELECT bot_auto FROM videos WHERE id = ?", (record_id,)) or {}).get("bot_auto"):
            _spawn(sync_library_video(record_id))  # yuklash davomida tayyor bo'lgan fayllar ham qo'shilsin
        elif remove_from_library and table != "videos":
            shutil.rmtree(Path(groups[0]["path"]).parent, ignore_errors=True)
            db.execute("DELETE FROM cloud_files WHERE id = ?", (record_id,))
    except Exception as e:
        traceback.print_exc()
        db.execute(f"UPDATE {table} SET bot_upload_status = 'error', bot_upload_error = ? WHERE id = ?",
                   (str(e)[:500], record_id))
        log(f"Botga yuklashda xato: {e}")
    finally:
        shutil.rmtree(split_root, ignore_errors=True)


# ------------------------------------------------------------------ tiklash arxivi (Kutubxonaga qaytarish)
RESTORE_STATE = {}  # item_id -> {"status": running|done|error, "message": ..., "video_id": ...}


async def _send_document(client, chat_id, path: Path, filename: str, caption: str) -> str:
    with open(path, "rb") as fh:
        resp = await client.post(_bot_url("sendDocument"), data={"chat_id": chat_id, "caption": caption},
                                 files={"document": (filename, fh, "application/octet-stream")})
    try:
        data = resp.json()
    except ValueError:
        data = {}
    msg = data.get("result") or {}
    media = msg.get("document") or msg.get("video") or msg.get("audio")
    if not data.get("ok") or not media:
        raise RuntimeError(f"Telegram xatosi ({filename}): {resp.text[:300]}")
    return media["file_id"], msg.get("message_id")


async def archive_project(v: dict, sent: dict, chat_id, title: str, folders: list, item_tag: str) -> list:
    """Loyiha arxivini Telegram'ga yuboradi. Qaytaradi: [(label, kind, filename, size, file_id, order)]."""
    loop = asyncio.get_event_loop()
    snap = await loop.run_in_executor(None, project_archive.snapshot, v["id"])
    zips, big, loc = project_archive.plan(snap, sent)
    out = SPLIT_DIR / f"archive_{v['id']}"
    shutil.rmtree(out, ignore_errors=True)
    caption = post_caption(title, project_archive.ARCHIVE_LABEL, folders, "file", item_tag) + " #arxiv"
    attachments, order = [], 900
    try:
        async with httpx.AsyncClient(timeout=UPLOAD_TIMEOUT) as client:
            for rel in big:  # yuborilmagan katta fayllar (masalan asl video)
                src = project_archive.STORAGE_DIR / rel
                parts = [src]
                if src.stat().st_size > transcription.TELEGRAM_MAX_PART_BYTES:
                    parts = await loop.run_in_executor(None, transcription.split_video_by_size, src, out / "parts" / rel)
                ids = []
                for i, part in enumerate(parts, start=1):
                    name = f"{src.stem}_{i:02d}{src.suffix}" if len(parts) > 1 else src.name
                    fid, mid = await _send_document(client, chat_id, Path(part), name, caption)
                    ids.append(fid)
                    attachments.append((project_archive.ARCHIVE_LABEL, "file", name, Path(part).stat().st_size, fid, order, mid))
                    order += 1
                loc[rel] = {"tg": ids}
            paths = await loop.run_in_executor(None, project_archive.write_zips, snap, zips, loc, out)
            for n, path in enumerate(paths, start=1):
                name = f"{title[:80]} — tiklash arxivi{f' {n}' if len(paths) > 1 else ''}.zip"
                fid, mid = await _send_document(client, chat_id, path, name, caption)
                attachments.append((project_archive.ARCHIVE_LABEL, "file", name, path.stat().st_size, fid, 1000 + n, mid))
    finally:
        shutil.rmtree(out, ignore_errors=True)
    return attachments


def _size(path) -> int:
    try:
        return Path(path).stat().st_size
    except OSError:
        return 0


def item_sources(item_id: str) -> dict:
    """{manba fayl: [file_id, ...]} - darsda Telegram'da turgan fayllar (arxivdan tashqari)."""
    out = {}
    for a in db.fetchall("SELECT src_path, telegram_file_id FROM idea_attachments WHERE related_type = 'item' "
                         "AND related_id = ? AND src_path IS NOT NULL AND COALESCE(group_label, '') != ? "
                         "ORDER BY COALESCE(group_order, 0), rowid", (item_id, project_archive.ARCHIVE_LABEL)):
        out.setdefault(a["src_path"], []).append(a["telegram_file_id"])
    return out


async def _mark_old(atts, note="♻️ Eski versiya"):
    """Darsdan chiqarilgan eski postlar guruhda qoladi, tagiga «eski versiya» yoziladi."""
    if not atts:
        return
    async with httpx.AsyncClient(timeout=30) as client:
        for a in atts:
            if a["tg_message_id"]:
                try:
                    await client.post(_bot_url("editMessageCaption"), data={
                        "chat_id": a["tg_chat_id"], "message_id": a["tg_message_id"],
                        "caption": f"{note} — {a['file_name'] or ''}"[:1000]})
                except Exception as e:
                    print(f"[bot_section] eski post: {e}", flush=True)
    for a in atts:
        db.execute("DELETE FROM idea_attachments WHERE id = ?", (a["id"],))


async def refresh_archive(v, item_id, owner_id, chat_id, title, folders, item_tag) -> bool:
    """Darsning tiklash arxivini (yangi) yuboradi, eskisini darsdan chiqaradi. Muvaffaqiyatli bo'lsa True."""
    old = db.fetchall("SELECT * FROM idea_attachments WHERE related_type = 'item' AND related_id = ? AND group_label = ?",
                      (item_id, project_archive.ARCHIVE_LABEL))
    try:
        atts = await archive_project(v, item_sources(item_id), chat_id, title, folders, item_tag)
    except Exception as e:
        traceback.print_exc()
        db.execute("UPDATE videos SET bot_upload_error = ? WHERE id = ?",
                   (f"Tiklash arxivi yuborilmadi, video Kutubxonada qoldirildi: {e}"[:500], v["id"]))
        db.log_line(v["id"], f"Tiklash arxivi yuborilmadi - Kutubxonadan o'chirilmadi: {e}")
        return False
    await _mark_old(old, "♻️ Eski arxiv (yangisi pastda)")
    now = db.now()
    for label, kind, name, size, fid, order, mid in atts:
        db.execute("INSERT INTO idea_attachments (id, user_id, related_type, related_id, file_kind, file_name, "
                   "file_size, telegram_file_id, group_label, group_order, created_at, tg_chat_id, tg_message_id) "
                   "VALUES (?, ?, 'item', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   (db.new_id(), owner_id, item_id, kind, name, size, fid, label, order, now, str(chat_id), mid))
    return True


async def archive_then_delete(v, sent, item_id, owner_id, chat_id, title, folders, item_tag) -> bool:
    """Albom uchun: avval arxiv, keyin o'chirish. Arxiv yuborilmasa video Kutubxonada QOLADI."""
    import app
    for path, ids in sent.items():  # albom manba fayllarini darsga bog'laymiz
        db.execute("UPDATE idea_attachments SET src_path = ?, src_size = ? WHERE related_id = ? AND src_path IS NULL",
                   (path, _size(path), item_id))
    if not await refresh_archive(v, item_id, owner_id, chat_id, title, folders, item_tag):
        return False
    app.delete_video_completely(v)
    return True


async def _download(client, file_id: str, dest: Path):
    resp = await client.post(_bot_url("getFile"), data={"file_id": file_id})
    data = resp.json()
    if not data.get("ok"):
        raise RuntimeError(f"Telegram'dan faylni olib bo'lmadi: {data.get('description') or resp.text[:200]}")
    file_path = data["result"]["file_path"]
    dest.parent.mkdir(parents=True, exist_ok=True)
    source = Path(file_path)
    if source.is_absolute() and source.is_file() and os.access(source, os.R_OK):
        await asyncio.get_event_loop().run_in_executor(None, shutil.copyfile, source, dest)
        return
    async with client.stream("GET", f"{LOCAL_BOT_API_URL.rstrip('/')}/file/bot{IDEA_BOT_TOKEN}/{file_path}") as r:
        if r.status_code >= 400:
            raise RuntimeError(f"Telegram'dan faylni olib bo'lmadi (HTTP {r.status_code}).")
        with open(dest, "wb") as fh:
            async for chunk in r.aiter_bytes(4 * 1024 * 1024):
                fh.write(chunk)


def _archive_atts(item_id: str) -> list:
    return db.fetchall("SELECT * FROM idea_attachments WHERE related_type = 'item' AND related_id = ? "
                       "AND group_label = ? AND file_name LIKE '%.zip' ORDER BY group_order", (item_id, project_archive.ARCHIVE_LABEL))


@router.post("/items/{item_id}/restore")
async def restore_item(item_id: str):
    """Video Bazadagi darsni tiklash arxividan Kutubxonaga avvalgi holatida qaytaradi."""
    owner = _owner()
    _item(owner, item_id)
    error = start_restore(item_id, owner["id"])
    if error:
        raise HTTPException(409 if "hozir" in error else 400, error)
    return {"ok": True}


def start_restore(item_id: str, owner_id: str, notify_chat=None):
    """Tiklashni boshlaydi (sayt va botdagi «Serverga jo'natish»). Xato matni yoki None."""
    if not _archive_atts(item_id):
        return ("Bu darsda tiklash arxivi yo'q (u arxiv funksiyasidan oldin yuklangan yoki faqat bitta video "
                "yuborilgan).")
    if (RESTORE_STATE.get(item_id) or {}).get("status") == "running":
        return "Bu dars hozir serverga jo'natilmoqda."
    RESTORE_STATE[item_id] = {"status": "running", "message": "Arxiv Telegram'dan olinmoqda..."}
    asyncio.create_task(_restore_job(item_id, owner_id, notify_chat))
    return None


async def _restore_job(item_id: str, owner_id: str, notify_chat=None):
    try:
        await _restore_core(item_id, owner_id)
    finally:
        if notify_chat is not None:
            st = RESTORE_STATE.get(item_id) or {}
            item = db.fetchone("SELECT title FROM idea_items WHERE id = ?", (item_id,)) or {}
            text = (f"✅ «{item.get('title', '')}» serverga qaytdi - Kutubxonada avvalgi holatida turibdi."
                    if st.get("status") == "done" else f"❌ «{item.get('title', '')}» serverga jo'natilmadi: {st.get('message')}")
            try:
                await ideaflow_bot.send_message(notify_chat, ideaflow_bot.escape_html(text))
            except Exception as e:
                print(f"[bot_section] restore notify: {e}", flush=True)


async def _restore_core(item_id: str, owner_id: str):
    loop = asyncio.get_event_loop()
    work = SPLIT_DIR / f"restore_{item_id}"
    shutil.rmtree(work, ignore_errors=True)
    written, state = [], RESTORE_STATE[item_id]
    try:
        zips = _archive_atts(item_id)
        async with httpx.AsyncClient(timeout=GET_FILE_TIMEOUT) as client:
            first = work / "arxiv_1.zip"
            await _download(client, zips[0]["telegram_file_id"], first)
            m = await loop.run_in_executor(None, project_archive.read_manifest, first)
            vid = m["video_id"]
            state["video_id"] = vid
            if db.fetchone("SELECT 1 FROM videos WHERE id = ?", (vid,)):
                raise RuntimeError("Bu dars Kutubxonada allaqachon bor.")
            need = project_archive.restore_size(m)
            if project_archive.disk_free() < need * 2 + 1024 ** 3:
                raise RuntimeError(f"Serverda joy yetmaydi: kerak ~{need * 2 / 1024 ** 3:.1f} GB.")
            if len(zips) < m.get("zip_count", 1):
                raise RuntimeError("Arxivning hamma qismlari Video Bazada topilmadi.")
            paths = [first]
            for n, att in enumerate(zips[1:m.get("zip_count", 1)], start=2):
                state["message"] = f"Arxiv {n}-qismi olinmoqda..."
                paths.append(work / f"arxiv_{n}.zip")
                await _download(client, att["telegram_file_id"], paths[-1])
            for p in paths:
                await loop.run_in_executor(None, project_archive.extract_zip, p, written)
            tg = [(rel, info["tg"]) for rel, info in m["files"].items() if "tg" in info]
            for k, (rel, ids) in enumerate(tg, start=1):
                state["message"] = f"Fayllar Telegram'dan olinmoqda ({k}/{len(tg)})..."
                target = project_archive.target_path(rel)
                parts = []
                for i, fid in enumerate(ids, start=1):
                    parts.append(work / "parts" / f"{k}_{i:03d}{target.suffix}")
                    await _download(client, fid, parts[-1])
                await loop.run_in_executor(None, project_archive.join_parts, parts, target)
                written.append(target)
        state["message"] = "Yozuvlar tiklanmoqda..."
        project_archive.insert_rows(m, owner_id, item_id)
        db.log_line(vid, "Video Bazadagi tiklash arxividan Kutubxonaga qaytarildi.")
        state.update(status="done", message="Kutubxonaga qaytarildi.")
    except Exception as e:
        traceback.print_exc()
        project_archive.remove_written(written)
        state.update(status="error", message=str(e)[:400])
    finally:
        shutil.rmtree(work, ignore_errors=True)


# ------------------------------------------------------------------ albom (bir nechta video - bitta xabar)
ALBUM_MAX = 10          # Telegram: bitta albomda ko'pi bilan 10 ta media
ALBUM_TIMEOUT = 4 * 60 * 60


@router.post("/upload-album")
async def upload_album(video_ids: str = Form(...), variant: str = Form("final"), folder_id: str = Form(""),
                       remove_from_library: bool = Form(False)):
    """Kutubxonadagi 2-10 ta videoni (masalan bitta modul) kanalga BITTA ALBOM qilib yuboradi. Saytda har biri
    Video Bazada alohida element bo'lib turadi. 1.9 GB dan katta video qismlarga bo'linadi; jami 10 tadan
    oshsa - ketma-ket bir nechta albom."""
    owner = _owner()
    if not IDEA_BOT_TOKEN:
        raise HTTPException(400, "Bot sozlanmagan (IDEA_BOT_TOKEN).")
    if variant not in VARIANTS:
        raise HTTPException(400, "Noto'g'ri variant.")
    ids = [x for x in dict.fromkeys(i.strip() for i in video_ids.split(",")) if x]
    if not 2 <= len(ids) <= ALBUM_MAX:
        raise HTTPException(400, f"Albom uchun 2 tadan {ALBUM_MAX} tagacha video tanlang.")
    column, suffix = VARIANTS[variant]
    videos = []
    for vid in ids:
        v = db.fetchone("SELECT * FROM videos WHERE id = ?", (vid,))
        if not v:
            raise HTTPException(404, f"Video topilmadi: {vid}")
        if v["bot_upload_status"] == "uploading":
            raise HTTPException(409, f"«{v['original_name']}» hozir botga yuklanmoqda.")
        path = v[column]
        if not path or not Path(path).exists():
            raise HTTPException(400, f"«{v['original_name']}»: bu variant uchun video fayli serverda yo'q.")
        videos.append({"id": vid, "path": path, "title": (Path(v["original_name"] or "video").stem + suffix)[:200]})
    if folder_id:
        _folder(owner, folder_id)
    for v in videos:
        db.execute("UPDATE videos SET bot_upload_status = 'uploading', bot_upload_error = NULL, bot_upload_progress = '', "
                   "bot_upload_folder_id = ?, bot_upload_title = ? WHERE id = ?", (folder_id or None, v["title"], v["id"]))
    asyncio.create_task(_album_job(videos, folder_id or None, remove_from_library, owner["id"], target_chat_id(owner)))
    return {"ok": True, "videos": len(videos)}


async def _album_job(videos, folder_id, remove_from_library, owner_id, chat_id):
    import app
    loop = asyncio.get_event_loop()
    split_root = SPLIT_DIR / f"album_{videos[0]['id']}"
    try:
        entries = []  # (video, part_no, n_parts, path)
        for v in videos:
            async with app._SPLIT_LOCK:
                out = split_root / v["id"]
                shutil.rmtree(out, ignore_errors=True)
                parts = await loop.run_in_executor(None, transcription.split_video_by_size, Path(v["path"]), out)
            for i, part in enumerate(parts, start=1):
                entries.append((v, i, len(parts), Path(part)))
        folders = folder_names(owner_id, folder_id)
        tags = {v["id"]: "#dars_" + re.sub(r"[^0-9a-z]", "", v["id"].lower())[:6] for v in videos}
        results = {v["id"]: [] for v in videos}
        total, done = len(entries), 0
        async with httpx.AsyncClient(timeout=ALBUM_TIMEOUT) as client:
            for b in range(0, total, ALBUM_MAX):
                batch = entries[b:b + ALBUM_MAX]
                for v, *_ in batch:
                    db.execute("UPDATE videos SET bot_upload_progress = ? WHERE id = ?", (f"{done}/{total}", v["id"]))
                media, thumbs = [], []
                with ExitStack() as stack:
                    files = {}
                    for k, (v, i, n, part) in enumerate(batch):
                        name = f"{v['title']}_{i:02d}.mp4" if n > 1 else f"{v['title']}.mp4"
                        files[f"f{k}"] = (name, stack.enter_context(open(part, "rb")), "video/mp4")
                        extra, thumb = await loop.run_in_executor(
                            None, transcription.telegram_video_fields, part, transcription.TELEGRAM_THUMB_DIR)
                        m = {"type": "video", "media": f"attach://f{k}", "supports_streaming": True,
                             "caption": post_caption(v["title"], None, folders, "video", tags[v["id"]], (i, n))}
                        m.update({key: int(val) for key, val in extra.items()})
                        if thumb:
                            files[f"t{k}"] = ("thumb.jpg", stack.enter_context(open(thumb, "rb")), "image/jpeg")
                            m["thumbnail"] = f"attach://t{k}"
                            thumbs.append(thumb)
                        media.append(m)
                    if len(media) == 1:
                        m = media[0]
                        body = {"chat_id": chat_id, "caption": m["caption"], "supports_streaming": "true",
                                **{key: str(m[key]) for key in ("width", "height", "duration") if key in m}}
                        files = {("video" if key == "f0" else "thumbnail"): val for key, val in files.items()}
                        resp = await client.post(_bot_url("sendVideo"), data=body, files=files)
                    else:
                        resp = await client.post(_bot_url("sendMediaGroup"), files=files,
                                                 data={"chat_id": chat_id, "media": json.dumps(media, ensure_ascii=False)})
                for t in thumbs:
                    t.unlink(missing_ok=True)
                try:
                    data = resp.json()
                except ValueError:
                    data = {}
                if not data.get("ok"):
                    raise RuntimeError(f"Telegram xatosi (albom): {resp.text[:300]}")
                messages = data["result"] if isinstance(data["result"], list) else [data["result"]]
                if len(messages) != len(batch):
                    raise RuntimeError(f"Telegram albomdagi {len(batch)} ta videodan {len(messages)} tasini qabul qildi.")
                for (v, i, n, part), msg in zip(batch, messages):
                    media_obj = msg.get("video") or msg.get("document")
                    if not media_obj:
                        raise RuntimeError("Telegram javobida video yo'q.")
                    kind = "video" if msg.get("video") else "file"
                    name = f"{v['title']}_{i:02d}.mp4" if n > 1 else f"{v['title']}.mp4"
                    results[v["id"]].append((media_obj["file_id"], kind, name, part.stat().st_size, msg.get("message_id")))
                    done += 1

        if folder_id and not db.fetchone("SELECT 1 FROM idea_folders WHERE id = ?", (folder_id,)):
            folder_id = None
        now = db.now()
        location = "🎬 Video Baza / " + ideaflow_bot.folder_path(owner_id, folder_id)
        item_ids = {}
        for v in videos:
            item_id = item_ids[v["id"]] = db.new_id()
            db.execute("INSERT INTO idea_items (id, user_id, folder_id, root_type, type, title, created_at, updated_at) "
                       "VALUES (?, ?, ?, ?, 'video', ?, ?, ?)", (item_id, owner_id, folder_id, ROOT, v["title"], now, now))
            for file_id, kind, name, size, msg_id in results[v["id"]]:
                db.execute("INSERT INTO idea_attachments (id, user_id, related_type, related_id, file_kind, file_name, "
                           "file_size, telegram_file_id, group_label, group_order, created_at, tg_chat_id, tg_message_id, tg_tag) "
                           "VALUES (?, ?, 'item', ?, ?, ?, ?, ?, NULL, 0, ?, ?, ?, ?)",
                           (db.new_id(), owner_id, item_id, kind, name, size, file_id, now, str(chat_id), msg_id, tags[v["id"]]))
            n = len(results[v["id"]])
            db.execute("UPDATE videos SET bot_upload_status = 'done', bot_upload_progress = ?, bot_item_id = ? WHERE id = ?",
                       (f"{n}/{n}", item_id, v["id"]))
            db.log_line(v["id"], f"Video Bazaga albom bilan yuklandi ({len(videos)} ta video): {location}")
        if remove_from_library:
            for v in videos:
                row = db.fetchone("SELECT * FROM videos WHERE id = ?", (v["id"],))
                if row:
                    sent = {str(Path(v["path"]).resolve()): [r[0] for r in results[v["id"]]]}
                    await archive_then_delete(row, sent, item_ids[v["id"]], owner_id, chat_id, v["title"], folders, tags[v["id"]])
    except Exception as e:
        traceback.print_exc()
        for v in videos:
            db.execute("UPDATE videos SET bot_upload_status = 'error', bot_upload_error = ? WHERE id = ?",
                       (f"Albom: {e}"[:500], v["id"]))
            db.log_line(v["id"], f"Albomni yuklashda xato: {e}")
    finally:
        shutil.rmtree(split_root, ignore_errors=True)


def recover_interrupted_uploads():
    for table in ("videos", "cloud_files"):
        db.execute(f"UPDATE {table} SET bot_upload_status = 'error', bot_upload_error = ? "
                   "WHERE bot_upload_status = 'uploading'",
                   ("Server qayta ishga tushdi - yuklash to'xtab qoldi. Qayta urinib ko'ring.",))


# ------------------------------------------------------------------ avtomatik yuborish va papka kuzatuvi
AUTO_KEY = "video_base_auto"


def auto_enabled() -> bool:
    return (db.get_setting(AUTO_KEY, "1") or "1") == "1"


@router.get("/auto")
def get_auto():
    return {"enabled": auto_enabled(), "target": video_base_channel(), "delete_days": delete_days()}


@router.post("/auto")
def set_auto(enabled: bool = Form(...)):
    db.set_setting(AUTO_KEY, "1" if enabled else "0")
    return {"enabled": enabled}


def library_folder_names(folder_id) -> list:
    names, cur = [], folder_id
    for _ in range(20):
        if not cur:
            break
        f = db.fetchone("SELECT name, parent_id FROM folders WHERE id = ?", (cur,))
        if not f:
            break
        names.insert(0, f["name"])
        cur = f["parent_id"]
    return names


def ensure_vb_folder(owner_id: str, names: list):
    """Kutubxona papka yo'lining Video Bazadagi nusxasi (nomi bo'yicha topadi, yo'qini ochadi)."""
    parent = None
    for name in names:
        rows = db.fetchall("SELECT id, name FROM idea_folders WHERE user_id = ? AND root_type = ? AND parent_folder_id IS ?",
                           (owner_id, ROOT, parent))
        f = next((r for r in rows if r["name"].casefold() == name.casefold()), None)
        if f:
            parent = f["id"]
            continue
        new_id = db.new_id()
        db.execute("INSERT INTO idea_folders (id, user_id, parent_folder_id, root_type, name, created_at, updated_at) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?)", (new_id, owner_id, parent, ROOT, name[:80], db.now(), db.now()))
        parent = new_id
    return parent


def learning_ready(video_id: str) -> bool:
    t = db.fetchone("SELECT export_status, export_video_path FROM learning_tracks WHERE video_id = ?", (video_id,))
    return bool(t and t["export_status"] == "ready" and t["export_video_path"] and Path(t["export_video_path"]).exists())


async def retag_item(item_id: str):
    """Guruh/kanaldagi postlar tagidagi yozuvni (nom, papka yo'li, heshteglar) hozirgi holatga moslaydi."""
    item = db.fetchone("SELECT * FROM idea_items WHERE id = ?", (item_id,))
    if not item or not IDEA_BOT_TOKEN:
        return
    folders = folder_names(item["user_id"], item["folder_id"])
    atts = db.fetchall("SELECT * FROM idea_attachments WHERE related_type = 'item' AND related_id = ? "
                       "AND tg_message_id IS NOT NULL ORDER BY COALESCE(group_order, 0), rowid", (item_id,))
    groups = {}
    for a in atts:
        groups.setdefault(a["group_order"] or 0, []).append(a)
    async with httpx.AsyncClient(timeout=30) as client:
        for parts in groups.values():
            for n, a in enumerate(parts, start=1):
                kind = a["file_kind"] if a["file_kind"] in ("video", "audio") else "file"
                caption = post_caption(item["title"], a["group_label"], folders, kind, a["tg_tag"] or "", (n, len(parts)))
                try:
                    await client.post(_bot_url("editMessageCaption"), data={
                        "chat_id": a["tg_chat_id"], "message_id": a["tg_message_id"], "caption": caption})
                except Exception as e:  # "message is not modified" va h.k. - muhim emas
                    print(f"[bot_section] editMessageCaption: {e}", flush=True)


def _spawn(coro):
    try:
        asyncio.get_running_loop().create_task(coro)
    except RuntimeError:
        coro.close()


async def sync_library_video(video_id: str):
    """Kutubxonadagi video uchun: papkada bo'lsa - Video Baza guruhiga avtomatik yuboradi
    (butun loyiha, Kutubxonadan O'CHIRMASDAN); avval yuborilgan bo'lsa - Video Bazadagi papkasini Kutubxona
    papkasiga moslab, guruhdagi postlar heshteglarini yangilaydi."""
    v = db.fetchone("SELECT * FROM videos WHERE id = ?", (video_id,))
    owner = ideaflow_bot.owner_profile()
    if not v or not owner or not IDEA_BOT_TOKEN:
        return
    item = db.fetchone("SELECT * FROM idea_items WHERE id = ?", (v["bot_item_id"],)) if v["bot_item_id"] else None
    if item and v["bot_auto"]:
        target = ensure_vb_folder(owner["id"], library_folder_names(v["folder_id"])) if v["folder_id"] else None
        if item["folder_id"] != target:
            db.execute("UPDATE idea_items SET folder_id = ?, updated_at = ? WHERE id = ?", (target, db.now(), item["id"]))
            db.log_line(video_id, "Video Bazadagi papkasi Kutubxonaga moslandi: " + ideaflow_bot.folder_path(owner["id"], target))
            await retag_item(item["id"])
        if v["bot_upload_status"] == "uploading" or not auto_enabled():
            return
        # Keyin tayyor bo'lgan yoki qayta yig'ilgan variantlar (subtitrli, ikkinchi ovoz, ...) darsga qo'shiladi.
        new_groups = changed_groups(v, item["id"])
        if new_groups:
            db.log_line(video_id, "Video Bazadagi darsga yangi/yangilangan fayllar yuborilmoqda: "
                        + ", ".join(g["label"] or "video" for g in new_groups))
            _start_upload("videos", video_id, new_groups, Path(v["original_name"] or "video").stem[:200],
                          item["folder_id"], False, owner, item_id=item["id"], archive=True)
        return
    if item or not auto_enabled() or not video_base_channel() or not v["folder_id"]:
        return
    if v["bot_upload_status"] == "uploading":
        return
    groups = project_files(v)
    if not groups:
        return
    target = ensure_vb_folder(owner["id"], library_folder_names(v["folder_id"]))
    db.execute("UPDATE videos SET bot_auto = 1 WHERE id = ?", (video_id,))
    db.log_line(video_id, "Video papkaga qo'yildi - butun loyiha Video Baza guruhiga avtomatik yuborilmoqda.")
    _start_upload("videos", video_id, groups, Path(v["original_name"] or "video").stem[:200], target, False, owner)


def changed_groups(v: dict, item_id: str) -> list:
    """Loyihaning darsda hali yo'q yoki keyin o'zgargan (hajmi boshqa) fayllari. O'zgarganlarining eski postlari
    «eski versiya» deb belgilanadi."""
    atts = db.fetchall("SELECT * FROM idea_attachments WHERE related_type = 'item' AND related_id = ? "
                       "AND COALESCE(group_label, '') != ?", (item_id, project_archive.ARCHIVE_LABEL))
    by_src = {}
    for a in atts:
        if a["src_path"]:
            by_src.setdefault(a["src_path"], []).append(a)
    next_order = max([a["group_order"] or 0 for a in atts if (a["group_order"] or 0) < 900] or [-1]) + 1
    out, stale = [], []
    for g in project_files(v):
        src = str(Path(g["path"]).resolve())
        have = by_src.get(src)
        if have and all((a["src_size"] or 0) == _size(src) for a in have):
            continue
        if have:
            stale += have
            g["order"] = have[0]["group_order"] or 0
        else:
            g["order"] = next_order
            next_order += 1
        out.append(g)
    if stale:
        _spawn(_mark_old(stale))
    return out


_PENDING_SYNC = {}


def sync_library_videos(video_ids, delay: float = 0):
    """delay>0 - kechiktirib (bir necha o'zgarish birga yuboriladi: masalan matn tahrirlanganda har saqlashda
    emas, to'xtagandan keyin bir marta)."""
    for vid in video_ids:
        if not delay:
            _spawn(sync_library_video(vid))
            continue
        old = _PENDING_SYNC.pop(vid, None)
        if old and not old.done():
            old.cancel()

        async def later(v=vid):
            await asyncio.sleep(delay)
            _PENDING_SYNC.pop(v, None)
            await sync_library_video(v)
        try:
            _PENDING_SYNC[vid] = asyncio.get_running_loop().create_task(later())
        except RuntimeError:
            pass


async def retag_items(item_ids):
    for iid in item_ids:
        await retag_item(iid)


# ------------------------------------------------------------------ fon xizmati: eski videolar va tozalash
DELETE_DAYS_KEY = "video_base_auto_delete_days"
MAINTENANCE_EVERY = 10 * 60
BUSY = {"generating", "running", "queued", "transcribing", "segmenting", "video_rendering", "uploading",
        "translating", "splitting", "restoring", "sending"}


def delete_days() -> float:
    try:
        return max(0.0, float(db.get_setting(DELETE_DAYS_KEY, "2") or 0))
    except ValueError:
        return 2.0


@router.post("/auto-delete")
def set_auto_delete(days: float = Form(...)):
    db.set_setting(DELETE_DAYS_KEY, str(max(0.0, days)))
    return {"days": delete_days()}


def video_busy(video_id: str) -> bool:
    """Video ustida hozir biror ish ketyaptimi (transkripsiya, TTS, render, yuklash...)."""
    rows = [db.fetchone("SELECT * FROM videos WHERE id = ?", (video_id,))]
    rows += db.fetchall("SELECT * FROM learning_tracks WHERE video_id = ?", (video_id,))
    rows += db.fetchall("SELECT * FROM audio_tracks WHERE video_id = ?", (video_id,))
    rows += db.fetchall("SELECT status FROM tts_jobs WHERE video_id = ?", (video_id,))
    for r in rows:
        if r and any(k.endswith("status") and str(val or "") in BUSY for k, val in r.items()):
            return True
    return False


def _older_than(ts: str, days: float) -> bool:
    from datetime import datetime, timedelta
    try:
        t = datetime.fromisoformat(str(ts).replace("Z", "").replace("T", " ")[:19])
    except ValueError:
        return False
    return datetime.utcnow() - t > timedelta(days=days)


async def backfill_once() -> bool:
    """Kutubxona papkalarida turgan, hali guruhga yuborilmagan bitta videoni yuboradi (navbat bilan)."""
    if db.fetchone("SELECT 1 FROM videos WHERE bot_upload_status = 'uploading'"):
        return False
    for v in db.fetchall("SELECT id, bot_item_id FROM videos WHERE folder_id IS NOT NULL "
                         "AND COALESCE(kind, 'pipeline') != 'split_only' AND COALESCE(bot_upload_status, 'none') "
                         "NOT IN ('uploading', 'error') ORDER BY created_at"):
        if v["bot_item_id"] and db.fetchone("SELECT 1 FROM idea_items WHERE id = ?", (v["bot_item_id"],)):
            continue
        if video_busy(v["id"]):
            continue
        await sync_library_video(v["id"])
        return True
    return False


def cleanup_candidates() -> list:
    """Avtomatik yuborilgan va N kun saytda ochilmagan videolar (o'chirishga nomzodlar)."""
    days = delete_days()
    out = []
    if not days:
        return out
    for v in db.fetchall("SELECT * FROM videos WHERE bot_auto = 1 AND bot_upload_status = 'done' AND bot_item_id IS NOT NULL"):
        item = db.fetchone("SELECT * FROM idea_items WHERE id = ?", (v["bot_item_id"],))
        if not item:
            continue
        last = max(str(v.get("last_opened_at") or ""), str(item["created_at"] or ""))
        if _older_than(last, days) and not video_busy(v["id"]):
            out.append(v)
    return out


CLEANUP_STATE = {"status": "idle", "done": 0, "total": 0, "message": ""}


@router.get("/cleanup")
def cleanup_preview():
    rows = cleanup_candidates()
    size = sum(sum(project_archive.snapshot(v["id"])["sizes"].values()) for v in rows)
    return {"days": delete_days(), "count": len(rows), "bytes": size,
            "videos": [v["original_name"] for v in rows][:50], "state": CLEANUP_STATE}


@router.post("/cleanup")
async def cleanup_start():
    _owner()
    if CLEANUP_STATE["status"] == "running":
        raise HTTPException(409, "O'chirish allaqachon ketyapti.")
    rows = cleanup_candidates()
    CLEANUP_STATE.update(status="running", done=0, total=len(rows), message="")

    async def job():
        try:
            CLEANUP_STATE["done"] = await cleanup_once(limit=10 ** 6)
            CLEANUP_STATE.update(status="done", message=f"{CLEANUP_STATE['done']} ta video serverdan o'chirildi.")
        except Exception as e:
            traceback.print_exc()
            CLEANUP_STATE.update(status="error", message=str(e)[:300])
    asyncio.create_task(job())
    return {"ok": True, "total": len(rows)}


async def cleanup_once(limit: int = 5) -> int:
    """Avtomatik yuborilgan va N kun saytda ochilmagan videoni serverdan o'chiradi - FAQAT yangi tiklash
    arxivi guruhga yetib borgandan keyin. Kerak bo'lsa botdagi «Serverga jo'natish» bilan qaytadi."""
    import app
    days = delete_days()
    owner = ideaflow_bot.owner_profile()
    if not days or not owner or not IDEA_BOT_TOKEN:
        return 0
    removed = 0
    for v in cleanup_candidates():
        if removed >= limit:
            break
        item = db.fetchone("SELECT * FROM idea_items WHERE id = ?", (v["bot_item_id"],))
        if changed_groups(v, item["id"]):  # avval yangi fayllar guruhga yetib borsin
            await sync_library_video(v["id"])
            for _ in range(4 * 60 * 60):
                await asyncio.sleep(1)
                row = db.fetchone("SELECT bot_upload_status s FROM videos WHERE id = ?", (v["id"],))
                if not row or row["s"] != "uploading":
                    break
            v = db.fetchone("SELECT * FROM videos WHERE id = ?", (v["id"],))
            if not v or v["bot_upload_status"] != "done" or changed_groups(v, item["id"]):
                continue  # yuborilmadi - o'chirilmaydi
        folders = folder_names(owner["id"], item["folder_id"])
        tag = "#dars_" + re.sub(r"[^0-9a-z]", "", v["id"].lower())[:6]
        chat = target_chat_id(owner)
        if not await refresh_archive(v, item["id"], owner["id"], chat, item["title"], folders, tag):
            continue  # arxiv yuborilmadi - o'chirilmaydi
        app.delete_video_completely(v)
        removed += 1
        try:
            await ideaflow_bot.send_message(owner["telegram_chat_id"], ideaflow_bot.escape_html(
                f"🗑 «{item['title']}» {days:g} kun ochilmagani uchun serverdan o'chirildi. Hammasi Video Bazada turibdi - "
                f"kerak bo'lsa darsni ochib «Serverga jo'natish» ni bosing."))
        except Exception as e:
            print(f"[bot_section] cleanup notify: {e}", flush=True)
    return removed


_MAINT = {"task": None}
_real_sleep = asyncio.sleep  # testlar asyncio.sleep'ni almashtirsa ham fon xizmati sekin aylanadi


def start_maintenance():
    t = _MAINT["task"]
    if t and not t.done() and t.get_loop() is asyncio.get_running_loop():
        return
    _MAINT["task"] = asyncio.get_running_loop().create_task(maintenance_loop())


def stop_maintenance():
    t = _MAINT["task"]
    if t and not t.done():
        t.cancel()
    _MAINT["task"] = None


async def maintenance_loop():
    await _real_sleep(60)
    while True:
        try:
            if auto_enabled() and video_base_channel():
                await backfill_once()  # o'chirish esa faqat Kutubxonadagi «O'chirishni boshlash» tugmasi bilan
        except Exception:
            traceback.print_exc()
        await _real_sleep(MAINTENANCE_EVERY)
