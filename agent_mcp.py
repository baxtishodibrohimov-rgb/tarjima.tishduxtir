"""
Agent (Claude) uchun ulanish: MCP server (/mcp) va agent kalitlari.

Claude Code yoki Claude ilovasi shu manzilga ulanadi va Darslik Studiyasining butun
quvurini (matn olish -> tasdiqlash -> tarjima -> audio -> yakuniy video -> Learning)
asboblar (tools) orqali boshqaradi. Agent foydalanuvchi bergan kalit bilan, aynan shu
foydalanuvchi huquqida ishlaydi: har bir asbob saytdagi mavjud API'ni ichkaridan chaqiradi,
shuning uchun barcha tekshiruvlar (holat, egalik, kvota, super-admin) o'zgarmay ishlaydi.

Kalit: Sozlamalar -> "Agent (Claude)" bo'limida yaratiladi (dsa_...), bazada faqat sha256
saqlanadi. So'rovda: "Authorization: Bearer dsa_..." yoki /mcp?token=dsa_...

MCP: Streamable HTTP, JSON javoblar (SSE'siz): initialize, ping, tools/list, tools/call.
"""
import asyncio
import collections
import hashlib
import json
import logging
import re
import secrets
import threading
import traceback
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, Response

import auth
import database as db
import keys_manager

router = APIRouter()

# --------------------------------------------------------------------------- server logi (xotirada)
# Dastur loglari Docker'ning stdout'iga ketadi va konteyner ichidan o'qib bo'lmaydi. Shuning uchun
# ogohlantirish va xatolarning (WARNING+, ASGI xatolari, fon oqimlaridagi istisnolar) oxirgi 500 tasi
# xotirada ham saqlanadi: agent ularni 'server_loglari' bilan o'qiydi (maxfiy kalitlar yashiriladi).
LOG_BUFFER: collections.deque = collections.deque(maxlen=500)
_REDACT = (
    re.compile(r"\b(?:sk|dsa)[-_][A-Za-z0-9_-]{6,}"),
    re.compile(r"(?i)(bearer\s+)[^\s,;\"']+"),
    re.compile(r"(?i)((?:api[-_ ]?key|authorization|token|password|secret)[\"']?\s*[:=]\s*[\"']?)[^\s,;\"'&]+"),
)


def redact(text: str) -> str:
    text = str(text or "")
    for pat in _REDACT:
        text = pat.sub(lambda m: (m.group(1) if m.lastindex else "") + "[YASHIRILDI]", text)
    return text


class _BufferHandler(logging.Handler):
    def emit(self, record: logging.LogRecord):
        try:
            msg = record.getMessage()
            if record.exc_info:
                msg += "\n" + "".join(traceback.format_exception(*record.exc_info))[-4000:]
            LOG_BUFFER.append({"vaqt": datetime.fromtimestamp(record.created, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                               "daraja": record.levelname, "manba": record.name, "xabar": redact(msg)[:5000]})
        except Exception:  # noqa: BLE001 - log yozuvchi hech qachon dasturni yiqitmasin
            pass


def _install_log_buffer():
    if getattr(logging, "_darslik_buffer_installed", False):
        return
    handler = _BufferHandler(level=logging.WARNING)
    for name in ("", "uvicorn.error", "asyncio"):
        logging.getLogger(name).addHandler(handler)
    previous = threading.excepthook

    def hook(args):
        LOG_BUFFER.append({"vaqt": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"), "daraja": "ERROR",
                           "manba": f"thread:{getattr(args.thread, 'name', '?')}",
                           "xabar": redact("".join(traceback.format_exception(args.exc_type, args.exc_value,
                                                                              args.exc_traceback)))[-5000:]})
        previous(args)
    threading.excepthook = hook
    logging._darslik_buffer_installed = True


_install_log_buffer()

SERVER_NAME = "darslik-studiyasi"
SERVER_VERSION = "1.0.0"
PROTOCOL_VERSIONS = ("2025-06-18", "2025-03-26", "2024-11-05")
AISHA_SETTING = "agent_aisha_key"

INSTRUCTIONS = (
    "Darslik Studiyasi: xorijiy tildagi stomatologiya dars videolarini o'zbekchaga o'giradi. "
    "Quvur: video Kutubxonada -> matn olish -> foydalanuvchi matnni tekshiradi -> tasdiqlash -> "
    "tarjima -> audio -> yakuniy video. Har qadamdan keyin 'video' yoki 'kutish' bilan holatni "
    "tekshiring va 'keyingi_qadam' maydoniga amal qiling. Pullik qadamlardan (matn olish, tarjima, "
    "audio) oldin taxminiy narxni foydalanuvchiga ayting. Botga (Telegram) yuborish faqat "
    "foydalanuvchi aniq tasdiqlasa."
)


# --------------------------------------------------------------------------- kalitlar

def _cookie_user(request: Request):
    """Kalitlarni faqat saytga parol bilan kirgan odam boshqaradi (agentning o'zi emas)."""
    if auth.agent_token_from_request(request) and not request.cookies.get(auth.SESSION_COOKIE):
        raise HTTPException(403, "Agent kalitlarini faqat saytdan boshqarish mumkin.")
    return auth.current_user()


def _mask(token_hash: str) -> str:
    return f"dsa_…{token_hash[-6:]}"


@router.get("/api/agent/tokens")
async def list_tokens(request: Request):
    user = _cookie_user(request)
    rows = db.fetchall("SELECT id, label, token_hash, created_at, last_used_at FROM agent_tokens "
                       "WHERE user_id = ? ORDER BY created_at DESC", (user["id"],))
    return [{"id": r["id"], "label": r["label"] or "", "masked": _mask(r["token_hash"]),
             "created_at": r["created_at"], "last_used_at": r["last_used_at"]} for r in rows]


@router.post("/api/agent/tokens")
async def create_token(request: Request):
    user = _cookie_user(request)
    try:
        body = await request.json()
    except ValueError:
        body = {}
    label = str((body or {}).get("label") or "Claude").strip()[:60] or "Claude"
    if db.fetchone("SELECT COUNT(*) n FROM agent_tokens WHERE user_id = ?", (user["id"],))["n"] >= 10:
        raise HTTPException(400, "Ko'pi bilan 10 ta agent kaliti. Keraksizini o'chiring.")
    token = auth.AGENT_TOKEN_PREFIX + secrets.token_urlsafe(32)
    tid = db.new_id()
    db.execute("INSERT INTO agent_tokens (id, user_id, token_hash, label, created_at) VALUES (?, ?, ?, ?, ?)",
               (tid, user["id"], hashlib.sha256(token.encode()).hexdigest(), label, db.now()))
    return {"id": tid, "label": label, "token": token}


@router.delete("/api/agent/tokens/{token_id}")
async def delete_token(token_id: str, request: Request):
    user = _cookie_user(request)
    db.execute("DELETE FROM agent_tokens WHERE id = ? AND user_id = ?", (token_id, user["id"]))
    return {"ok": True}


@router.get("/api/agent/aisha-key")
async def get_aisha_key(request: Request):
    user = _cookie_user(request)
    enc = db.get_user_setting(user["id"], AISHA_SETTING)
    return {"saved": bool(enc), "masked": keys_manager.mask_key(keys_manager.decrypt_raw(enc)) if enc else ""}


@router.post("/api/agent/aisha-key")
async def set_aisha_key(request: Request):
    user = _cookie_user(request)
    body = await request.json()
    key = str((body or {}).get("key") or "").strip()
    db.set_user_setting(user["id"], AISHA_SETTING, keys_manager.encrypt_raw(key) if key else "")
    return {"ok": True, "saved": bool(key)}


def _aisha_key_for(user_id: str) -> str:
    enc = db.get_user_setting(user_id, AISHA_SETTING)
    return keys_manager.decrypt_raw(enc) if enc else ""


# --------------------------------------------------------------------------- ichki chaqiruv

class ToolError(Exception):
    pass


class Ctx:
    def __init__(self, token: str, user: dict, base_url: str):
        self.token = token
        self.user = user
        self.base_url = base_url.rstrip("/")

    async def call(self, method: str, path: str, **kw) -> Any:
        """Saytning o'z API'sini shu foydalanuvchi kaliti bilan ichkaridan chaqiradi."""
        import app as app_module
        transport = httpx.ASGITransport(app=app_module.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://darslik.internal", timeout=300) as c:
            r = await c.request(method, path, headers={"Authorization": f"Bearer {self.token}"}, **kw)
        if r.status_code >= 400:
            try:
                detail = r.json().get("detail")
            except ValueError:
                detail = r.text[:300]
            if isinstance(detail, dict) and detail.get("kind") == "empty_segments":
                detail = (f"{detail['count']} ta tarjima bloki bo'sh (masalan {detail['indices']}). "
                          "Avval 'bosh_tarjimalarni_toldirish' qiling yoki bo_sh_bloklarni_otkazish=true bering.")
            raise ToolError(f"{detail or r.text[:300]} (HTTP {r.status_code})")
        return r.json() if r.content else {}


STATUS_UZ = {
    "uploaded": "yuklangan", "segmenting": "bo'laklarga bo'linmoqda", "segments_ready": "bo'laklar tayyor",
    "transcribing": "matn olinmoqda", "transcription_ready": "matn tayyor (tekshirish va tasdiqlash kerak)",
    "transcription_approved": "matn tasdiqlangan", "translation_ready": "tarjima tayyor",
    "audio_processing": "audio yaratilmoqda", "audio_ready": "audio tayyor",
    "video_rendering": "yakuniy video yig'ilmoqda", "completed": "tayyor", "failed": "xato",
    "cancelled": "bekor qilingan",
}
BLOCK_UZ = {
    "paused": "foydalanuvchi to'xtatgan", "api_key": "ishlaydigan API kalit yo'q",
    "repetition": "Whisper takrorlanishi aniqlandi", "chunk_errors": "ba'zi bo'laklar xato bilan tugadi",
    "error": "xato",
}
ACTIVE_STATUSES = ("segmenting", "transcribing", "audio_processing", "video_rendering")


def _is_busy(v: dict) -> bool:
    if v.get("blocked_reason"):
        return False
    lt = v.get("learning_track") or {}
    return (v["status"] in ACTIVE_STATUSES or v.get("translation_status") == "generating"
            or v.get("subtitled_video_status") == "generating" or v.get("telegram_send_status") == "sending"
            or lt.get("audio_status") == "generating" or lt.get("final_video_status") == "generating"
            or lt.get("intro_status") == "generating" or lt.get("export_status") == "generating"
            or any(t.get("audio_status") == "generating" or t.get("final_video_status") == "generating"
                   for t in v.get("audio_tracks") or []))


def next_step(v: dict) -> str:
    """Agent uchun: hozir nima qilish kerak (o'zbekcha, asbob nomi bilan)."""
    st, br = v["status"], v.get("blocked_reason")
    if br == "paused":
        return "Ish to'xtatilgan. Davom ettirish: ish_boshqaruvi(amal='resume')."
    if br == "api_key":
        return "API kalit yo'q yoki ishlamayapti. Foydalanuvchiga Sozlamalar -> API kalitlar'ni tekshirishni ayting, keyin ish_boshqaruvi(amal='resume')."
    if br in ("repetition", "chunk_errors", "error"):
        return (f"To'xtadi: {BLOCK_UZ.get(br, br)}. Xato matnini foydalanuvchiga ko'rsating; qayta urinish: "
                "ish_boshqaruvi(amal='retry').")
    if v.get("translation_status") == "generating":
        return "Tarjima qilinmoqda - kutish(...)."
    if st in ACTIVE_STATUSES:
        return "Jarayon ketmoqda - kutish(...) bilan tugashini kuting."
    if st in ("uploaded", "cancelled"):
        return ("Matn olish: matn_olish(provayder='elevenlabs') yoki bepul matn_olish(provayder='local') - bo'laklash shart emas. "
                "OpenAI Whisper kerak bo'lsa avval bolaklash(), keyin matn_olish(provayder='openai').")
    if st == "segments_ready":
        return "Bo'laklar tayyor: matn_olish(provayder='openai')."
    if st == "transcription_ready":
        issues = v.get("flagged_issues_count") or 0
        extra = f" {issues} ta shubhali joy bor - ularni ko'rsating." if issues else ""
        return ("Matn tayyor. original_matn() bilan o'qing, kerak bo'lsa original_matnni_tuzatish(), "
                f"foydalanuvchi rozi bo'lsa matnni_tasdiqlash().{extra}")
    if st == "transcription_approved":
        return "Matn tasdiqlangan: tarjima_qilish(provayder='openai' yoki 'claude')."
    if st == "translation_ready":
        return "Tarjima tayyor: tarjima_matni() bilan tekshiring, audio_narxi() -> foydalanuvchiga narx -> audio_yaratish()."
    if st == "audio_ready":
        return "Audio tayyor: video_yigish()."
    if st == "completed":
        return ("Yakuniy video tayyor: natija_fayllari(). Ixtiyoriy: subtitrli_video(), Learning (learning_srt_yuklash), "
                "botga_yuborish (faqat foydalanuvchi tasdiqlasa).")
    if st == "failed":
        return "Xato bilan tugagan: xatoni ko'rsating, ish_boshqaruvi(amal='retry')."
    return "Holatni foydalanuvchiga ko'rsating."


def brief(v: dict, full: bool = False) -> dict:
    out = {
        "id": v["id"], "nomi": v["original_name"], "holat": v["status"],
        "holat_uz": STATUS_UZ.get(v["status"], v["status"]),
        "toxtash_sababi": BLOCK_UZ.get(v["blocked_reason"], v["blocked_reason"]) if v.get("blocked_reason") else None,
        "jarayonda": _is_busy(v), "foiz": v.get("progress"), "xabar": v.get("message"), "xato": v.get("error"),
        "davomiylik_sek": round(v["duration"] or 0, 1) if v.get("duration") else None,
        "matn_tasdiqlangan": v.get("transcript_approved"), "tarjima": v.get("translation_status"),
        "audio": v.get("audio_status"), "yakuniy_video": v.get("final_video_status"),
        "xarajat_usd": round(v.get("cost_total") or 0, 4), "xarajat_som": round(v.get("cost_total_som") or 0),
        "keyingi_qadam": next_step(v),
    }
    if full:
        out["shubhali_joylar_soni"] = v.get("flagged_issues_count") or 0
        out["shubhali_joylar"] = (v.get("flagged_issues") or [])[:30]
        out["tarjima_ogohlantirishlari"] = (v.get("translation_warnings") or [])[:30]
        out["matn_provayderi"] = v.get("stt_provider")
        out["subtitrli_video"] = v.get("subtitled_video_status")
        out["telegram"] = {"holat": v.get("telegram_send_status"), "xato": v.get("telegram_send_error")}
        out["audio_ishi"] = v.get("tts_job")
        out["qoshimcha_treklar"] = v.get("audio_tracks") or []
        lt = v.get("learning_track")
        out["learning"] = ({k: lt.get(k) for k in ("srt_filename", "srt_status", "segment_count", "audio_status",
                                                   "final_video_status", "intro_status", "export_status",
                                                   "subtitled_video_status", "error", "intro_error")}
                           if lt else None)
        errs = error_report(v["id"], samples=3)
        if errs["jami_xato_segmentlar"] or errs["ish_xatolari"]:
            out["xatolar_qisqa"] = errs
            out["xatolar_eslatma"] = "To'liq tafsilot: xatolar(video_id)."
        chunks = v.get("chunks") or []
        if chunks:
            by = {}
            for c in chunks:
                by[c["status"]] = by.get(c["status"], 0) + 1
            out["bolaklar"] = by
        out["songgi_loglar"] = [f"{l.get('ts', '')} {l.get('message', '')}".strip() for l in (v.get("logs") or [])[-8:]]
    return out


async def _video(ctx: Ctx, video_id: str) -> dict:
    return await ctx.call("GET", f"/api/videos/{video_id}")


def _req(args: dict, key: str) -> str:
    val = str(args.get(key) or "").strip()
    if not val:
        raise ToolError(f"'{key}' kerak.")
    return val


# --------------------------------------------------------------------------- asboblar

Handler = Callable[[Ctx, dict], Awaitable[Any]]
TOOLS: list[dict] = []


def tool(name: str, description: str, props: dict = None, required: list = None):
    def deco(fn: Handler):
        TOOLS.append({"name": name, "description": description, "handler": fn,
                      "inputSchema": {"type": "object", "properties": props or {}, "required": required or [],
                                      "additionalProperties": False}})
        return fn
    return deco


VID = {"video_id": {"type": "string", "description": "Video ID (videolar asbobidan)."}}
RANGE = {"boshlash": {"type": "integer", "minimum": 0, "description": "Qaysi blokdan (0 dan)."},
         "soni": {"type": "integer", "minimum": 1, "maximum": 400, "description": "Nechta blok (standart 150)."}}
EDITS = {"tuzatishlar": {"type": "array", "description": "Tuzatiladigan bloklar.", "items": {
    "type": "object", "properties": {"index": {"type": "integer", "minimum": 0}, "matn": {"type": "string"}},
    "required": ["index", "matn"], "additionalProperties": False}}}


@tool("holat", "Dastur holati: kim ulangan, disk, qaysi API kalitlari bor, til va mavzu ro'yxati. Ishni shundan boshlang.")
async def t_holat(ctx: Ctx, a: dict):
    me, storage, keys, groups, langs = await asyncio.gather(
        ctx.call("GET", "/api/auth/me"), ctx.call("GET", "/api/storage"), ctx.call("GET", "/api/api-keys"),
        ctx.call("GET", "/api/glossary/groups"), ctx.call("GET", "/api/transcribe-languages"))
    active = {}
    for k in keys:
        if k.get("active"):
            active[k.get("provider") or "openai"] = active.get(k.get("provider") or "openai", 0) + 1
    return {"foydalanuvchi": me, "disk": storage, "faol_kalitlar": active,
            "aisha_kaliti_saqlangan": bool(_aisha_key_for(ctx.user["id"])),
            "mavzu_guruhlari": groups, "tillar": langs,
            "eslatma": "Aisha ovozi uchun kalit Sozlamalar -> Agent (Claude) bo'limida saqlanadi; bo'lmasa OpenAI ovozi ishlatiladi."}


@tool("videolar", "Kutubxonadagi videolar ro'yxati (qisqa holati va keyingi qadami bilan).", {
    "qidiruv": {"type": "string", "description": "Nomida shu so'z borlari."},
    "holat": {"type": "string", "description": "Faqat shu holatdagilar (masalan completed, translation_ready)."},
    "papka_id": {"type": "string"}, "soni": {"type": "integer", "minimum": 1, "maximum": 300}})
async def t_videolar(ctx: Ctx, a: dict):
    rows = await ctx.call("GET", "/api/videos")
    q = str(a.get("qidiruv") or "").lower()
    rows = [v for v in rows if (not q or q in (v["original_name"] or "").lower())
            and (not a.get("holat") or v["status"] == a["holat"])
            and (not a.get("papka_id") or v.get("folder_id") == a["papka_id"])]
    lim = int(a.get("soni") or 100)
    return {"jami": len(rows), "videolar": [{**brief(v), "papka_id": v.get("folder_id")} for v in rows[:lim]]}


@tool("papkalar", "Kutubxona papkalari.")
async def t_papkalar(ctx: Ctx, a: dict):
    return await ctx.call("GET", "/api/folders")


@tool("papka_yaratish", "Kutubxonada yangi papka ochadi (ichki papka uchun ota_papka_id bering). Shu nomli papka "
      "o'sha joyda bo'lsa, yangisini ochmaydi - mavjudini qaytaradi.", {
          "nomi": {"type": "string", "description": "Papka nomi, masalan '5-modul'."},
          "ota_papka_id": {"type": "string", "description": "Qaysi papka ichida (bo'sh - eng yuqori daraja). papkalar() dan."}},
      ["nomi"])
async def t_papka_yaratish(ctx: Ctx, a: dict):
    name = _req(a, "nomi")[:120]
    parent = str(a.get("ota_papka_id") or "").strip()
    try:
        made = await ctx.call("POST", "/api/folders", data={"name": name, "parent_id": parent})
        return {"yaratildi": True, **made}
    except ToolError as e:
        if "HTTP 409" not in str(e):
            raise
    existing = next((f for f in await ctx.call("GET", "/api/folders")
                     if (f["parent_id"] or "") == parent and f["name"].casefold() == name.casefold()), None)
    if not existing:
        raise ToolError("Shu nomli papka bor, lekin topilmadi.")
    return {"yaratildi": False, "xabar": "Bu papka allaqachon bor - shu ishlatiladi.", **existing}


@tool("papkaga_qoyish", "Videoni papkaga qo'yish (papka_id bo'sh bo'lsa - papkadan chiqarish).",
      {**VID, "papka_id": {"type": "string"}}, ["video_id"])
async def t_papkaga(ctx: Ctx, a: dict):
    return await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/folder", data={"folder_id": a.get("papka_id") or ""})


@tool("video", "Bitta videoning to'liq holati: bosqichlar, shubhali joylar, xarajat, loglar, keyingi qadam.", VID, ["video_id"])
async def t_video(ctx: Ctx, a: dict):
    v = await _video(ctx, _req(a, "video_id"))
    out = brief(v, full=True)
    if v["status"] in ("uploaded", "segments_ready", "cancelled") and v.get("duration"):
        import stt_elevenlabs
        import transcription
        import local_stt
        out["taxminiy_narx_usd"] = {
            "matn_olish_elevenlabs": round(stt_elevenlabs.estimate_cost(v["duration"], True), 3),
            "matn_olish_openai": round(transcription.estimate_whisper_cost(v["duration"]), 3),
            "matn_olish_lokal": 0.0 if local_stt.is_installed() else "o'rnatilmagan"}
    return out


@tool("kutish", "Jarayon (matn olish, tarjima, audio, video yig'ish...) tugashini yoki holat o'zgarishini kutadi. "
      "Tugamasa ham vaqt tugagach joriy holatni qaytaradi - kerak bo'lsa yana chaqiring.",
      {**VID, "sekund": {"type": "integer", "minimum": 5, "maximum": 600, "description": "Ko'pi bilan qancha kutish (standart 90)."}},
      ["video_id"])
async def t_kutish(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    limit = min(max(int(a.get("sekund") or 90), 5), 600)
    v = await _video(ctx, vid)
    key = lambda x: (x["status"], x.get("blocked_reason"), x.get("translation_status"), x.get("audio_status"),
                     x.get("final_video_status"), json.dumps(x.get("learning_track") or {}, sort_keys=True, default=str))
    start = key(v)
    waited = 0
    while _is_busy(v) and waited < limit:
        await asyncio.sleep(5)
        waited += 5
        v = await _video(ctx, vid)
        if key(v) != start and not _is_busy(v):
            break
    return {**brief(v, full=True), "kutildi_sek": waited, "hali_davom_etmoqda": _is_busy(v)}


@tool("bulut_fayllari", "Bulutdagi fayllar (faqat super-admin). Video tanlab bulutdan_kutubxonaga bilan Kutubxonaga o'tkaziladi.",
      {"tur": {"type": "string", "enum": ["video", "file", "zip"], "description": "Faqat shu turdagilar."}})
async def t_bulut(ctx: Ctx, a: dict):
    return await ctx.call("GET", "/api/cloud-files", params={"kind": a["tur"]} if a.get("tur") else None)


@tool("bulutdan_kutubxonaga", "Bulutdagi videoni Kutubxonaga (tarjima quvuriga) o'tkazadi va yangi video_id qaytaradi.",
      {"bulut_id": {"type": "string"}}, ["bulut_id"])
async def t_bulutdan(ctx: Ctx, a: dict):
    return await ctx.call("POST", f"/api/cloud-files/{_req(a, 'bulut_id')}/use-in-pipeline")


@tool("bolaklash", "Faqat OpenAI Whisper uchun: videoni ~5 daqiqalik audio bo'laklarga bo'ladi (bepul). ElevenLabs uchun kerak emas.",
      VID, ["video_id"])
async def t_bolaklash(ctx: Ctx, a: dict):
    return await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/segment")


@tool("matn_olish", "Videodan original matn olishni boshlaydi. elevenlabs/openai PULLIK (oldin video() dagi taxminiy narxni ayting); "
      "local - BEPUL, serverning o'zida (sifat whisper-1 bilan bir xil, lekin ancha sekin: 1 soatlik dars bir necha soat). Keyin kutish() bilan tugashini kuting.", {
          **VID,
          "provayder": {"type": "string", "enum": ["elevenlabs", "openai", "local"],
                        "description": "Standart elevenlabs. local - bepul lokal Whisper (spikerlarni ham ajratadi)."},
          "til": {"type": "string", "description": "Til kodi (ru, en, ...); bo'sh - avtomatik aniqlash."},
          "mavzu": {"type": "string", "description": "Lug'at mavzu guruhi (holat() dagi mavzu_guruhlari)."},
          "korsatma": {"type": "string", "description": "Whisper uchun qo'shimcha ko'rsatma."},
          "spikerlar": {"type": "boolean", "description": "Spikerlarni ajratish."},
          "spikerlar_soni": {"type": "integer", "minimum": 0, "maximum": 32}}, ["video_id"])
async def t_matn_olish(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    data = {"language": a.get("til") or "", "instruction": a.get("korsatma") or "", "topic_group": a.get("mavzu") or "",
            "stt_provider": a.get("provayder") or "elevenlabs", "diarize": str(bool(a.get("spikerlar"))).lower(),
            "num_speakers": str(int(a.get("spikerlar_soni") or 0))}
    await ctx.call("POST", f"/api/videos/{vid}/transcribe", data=data)
    return {"ok": True, "xabar": "Matn olish boshlandi. kutish() bilan kuting."}


@tool("original_matn", "Olingan original matn bloklari (index, vaqt, matn, spiker).", {**VID, **RANGE}, ["video_id"])
async def t_original(ctx: Ctx, a: dict):
    blocks = await ctx.call("GET", f"/api/videos/{_req(a, 'video_id')}/transcript/blocks")
    s = int(a.get("boshlash") or 0)
    n = int(a.get("soni") or 150)
    return {"jami": len(blocks), "bloklar": blocks[s:s + n]}


async def _apply_edits(ctx: Ctx, vid: str, get_path: str, save_path: str, text_key: str, edits: list):
    if not edits:
        raise ToolError("'tuzatishlar' bo'sh.")
    blocks = await ctx.call("GET", get_path)
    texts = [b[text_key] or "" for b in blocks]
    for e in edits:
        i = int(e["index"])
        if not 0 <= i < len(texts):
            raise ToolError(f"Blok {i} yo'q (jami {len(texts)}).")
        texts[i] = str(e["matn"])
    return await ctx.call("POST", save_path, json={"texts": texts})


@tool("original_matnni_tuzatish", "Original matnning ko'rsatilgan bloklarini tuzatadi (qayta pul sarflanmaydi). Faqat matn tasdiqlanmasdan oldin.",
      {**VID, **EDITS}, ["video_id", "tuzatishlar"])
async def t_orig_fix(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    return await _apply_edits(ctx, vid, f"/api/videos/{vid}/transcript/blocks",
                              f"/api/videos/{vid}/transcript/save-blocks", "text", a.get("tuzatishlar") or [])


@tool("matnni_tasdiqlash", "Original matnni tasdiqlaydi (foydalanuvchi tekshirgandan keyin). Shundan keyin tarjima mumkin.", VID, ["video_id"])
async def t_tasdiq(ctx: Ctx, a: dict):
    return await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/approve")


@tool("tarjima_qilish", "PULLIK (arzon). Tasdiqlangan matnni o'zbekchaga avtomatik tarjima qiladi. Keyin kutish().", {
    **VID, "provayder": {"type": "string", "enum": ["openai", "claude"], "description": "Standart openai (gpt-4o-mini)."}},
    ["video_id"])
async def t_tarjima(ctx: Ctx, a: dict):
    await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/translate", data={"provider": a.get("provayder") or "openai"})
    return {"ok": True, "xabar": "Tarjima boshlandi. kutish() bilan kuting."}


@tool("bosh_tarjimalarni_toldirish", "Tarjimada bo'sh qolgan bloklarni avtomatik to'ldiradi.", {
    **VID, "provayder": {"type": "string", "enum": ["openai", "claude"]}}, ["video_id"])
async def t_fill(ctx: Ctx, a: dict):
    return await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/translate/fill-empty",
                          data={"provider": a.get("provayder") or "openai"})


@tool("tarjima_srt_yuklash", "Tayyor o'zbekcha SRT matnini tarjima sifatida yuklaydi (avtomatik tarjima o'rniga).",
      {**VID, "srt": {"type": "string", "description": "SRT faylning to'liq matni."}}, ["video_id", "srt"])
async def t_srt(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    files = {"file": ("tarjima.srt", _req(a, "srt").encode("utf-8"), "application/x-subrip")}
    return await ctx.call("POST", f"/api/videos/{vid}/translate/srt-direct", files=files)


@tool("tarjima_matni", "Tarjima bloklari: original va o'zbekcha matn yonma-yon.", {**VID, **RANGE}, ["video_id"])
async def t_tarjima_matni(ctx: Ctx, a: dict):
    blocks = await ctx.call("GET", f"/api/videos/{_req(a, 'video_id')}/translation/blocks")
    s = int(a.get("boshlash") or 0)
    n = int(a.get("soni") or 150)
    keep = ("index", "start", "end", "original_text", "translation_text", "speaker")
    return {"jami": len(blocks), "bosh_bloklar": [b["index"] for b in blocks if not (b["translation_text"] or "").strip()][:50],
            "bloklar": [{k: b.get(k) for k in keep} for b in blocks[s:s + n]]}


@tool("tarjimani_tuzatish", "O'zbekcha tarjimaning ko'rsatilgan bloklarini tuzatadi. Audio bor bo'lsa faqat o'zgargan gaplar qayta yaratiladi.",
      {**VID, **EDITS}, ["video_id", "tuzatishlar"])
async def t_tarjima_fix(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    return await _apply_edits(ctx, vid, f"/api/videos/{vid}/translation/blocks",
                              f"/api/videos/{vid}/translation/save-blocks", "translation_text", a.get("tuzatishlar") or [])


VOICE = {
    "provayder": {"type": "string", "enum": ["openai", "aisha"], "description": "Standart: Aisha kaliti saqlangan bo'lsa aisha, aks holda openai."},
    "ovoz": {"type": "string", "description": "OpenAI ovozi (alloy, nova, onyx, coral, sage...)."},
    "kayfiyat": {"type": "string", "description": "Aisha kayfiyati (Neutral, Happy...)."}}


def _provider(ctx: Ctx, a: dict) -> str:
    return a.get("provayder") or ("aisha" if _aisha_key_for(ctx.user["id"]) else "openai")


def _voice(ctx: Ctx, provider: str, a: dict) -> tuple:
    """Ovoz berilmasa - Sozlamalardagi standart (bo'sh ovoz OpenAI'da har gapni yiqitadi)."""
    import tts
    return tts.default_voice(provider, a.get("ovoz") or "", a.get("kayfiyat") or "", ctx.user["id"])


@tool("audio_narxi", "Audio yaratishdan oldin: nechta gap keshdan bepul, nechtasi yangi va taxminiy narx.", {**VID, **VOICE}, ["video_id"])
async def t_audio_narx(ctx: Ctx, a: dict):
    p = _provider(ctx, a)
    voice, mood = _voice(ctx, p, a)
    est = await ctx.call("GET", f"/api/videos/{_req(a, 'video_id')}/tts-estimate",
                         params={"provider": p, "voice": voice, "mood": mood})
    return {"provayder": p, "ovoz": voice, "kayfiyat": mood if p == "aisha" else None, **est}


async def _start_audio(ctx: Ctx, a: dict, path: str, extra: dict = None):
    p = _provider(ctx, a)
    key = _aisha_key_for(ctx.user["id"]) if p == "aisha" else ""
    if p == "aisha" and not key:
        raise ToolError("Aisha kaliti saqlanmagan: Sozlamalar -> Agent (Claude) bo'limida saqlang yoki provayder='openai' bering.")
    voice, mood = _voice(ctx, p, a)
    data = {"provider": p, "voice": voice, "mood": mood,
            "instructions": a.get("korsatma") or "", "aisha_key": key, **(extra or {})}
    return {"provayder": p, "ovoz": voice, **(await ctx.call("POST", path, data=data))}


@tool("audio_yaratish", "PULLIK. O'zbekcha ovoz yaratadi (avval audio_narxi va foydalanuvchiga narx). Keyin kutish(), so'ng video_yigish().", {
    **VID, **VOICE, "korsatma": {"type": "string", "description": "OpenAI ovoz ko'rsatmasi."},
    "bosh_bloklarni_otkazish": {"type": "boolean", "description": "Bo'sh tarjima bloklarini ovozsiz qoldirish."}}, ["video_id"])
async def t_audio(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    return await _start_audio(ctx, a, f"/api/videos/{vid}/audio",
                              {"skip_empty": str(bool(a.get("bosh_bloklarni_otkazish"))).lower()})


@tool("video_yigish", "Audio tayyor bo'lgach yakuniy videoni yig'adi (bepul). Keyin kutish().", VID, ["video_id"])
async def t_render(ctx: Ctx, a: dict):
    return await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/render")


@tool("subtitrli_video", "Yakuniy videoga subtitr kuydirilgan alohida nusxa yaratadi (bepul, ixtiyoriy).", {
    **VID, "trek": {"type": "string", "description": "Bo'sh - asosiy; 'openai'/'aisha' - qo'shimcha trek; 'learning' - Learning videosi."}},
    ["video_id"])
async def t_burn(ctx: Ctx, a: dict):
    data = {"provider": a["trek"]} if a.get("trek") else {}
    return await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/subtitle-burn", data=data)


@tool("ish_boshqaruvi", "To'xtatish, davom ettirish, qayta urinish yoki bekor qilish.", {
    **VID, "amal": {"type": "string", "enum": ["pause", "resume", "retry", "cancel"]}}, ["video_id", "amal"])
async def t_job(ctx: Ctx, a: dict):
    return await ctx.call("POST", f"/api/jobs/{_req(a, 'video_id')}/{_req(a, 'amal')}")


@tool("xarajatlar", "Xarajatlar: video_id berilsa shu video bo'yicha, aks holda umumiy (kun/hafta/oy).", {
    "video_id": {"type": "string"}})
async def t_costs(ctx: Ctx, a: dict):
    if a.get("video_id"):
        return await ctx.call("GET", f"/api/videos/{a['video_id']}/costs")
    return await ctx.call("GET", "/api/costs")


@tool("natija_fayllari", "Tayyor fayllar (mp4, srt, vtt, txt) va ularni yuklab olish havolalari (saytga kirgan brauzerda ochiladi).",
      VID, ["video_id"])
async def t_results(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    rows = await ctx.call("GET", f"/api/videos/{vid}/results")
    return {"fayllar": [{**r, "havola": f"{ctx.base_url}/api/results/{r['id']}/download"} for r in rows],
            "yakuniy_video": f"{ctx.base_url}/api/videos/{vid}/final-download"}


@tool("learning_srt_yuklash", "«Ruscha o'rganish» uchun foydalanuvchi tayyorlagan Learning SRT matnini yuklaydi (matn tasdiqlangan bo'lishi kerak).",
      {**VID, "srt": {"type": "string"}, "fayl_nomi": {"type": "string", "description": "Masalan DARS_LEARNING.srt"}},
      ["video_id", "srt"])
async def t_learning_srt(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    name = str(a.get("fayl_nomi") or "learning.srt")
    if not name.lower().endswith(".srt"):
        name += ".srt"
    files = {"file": (name, _req(a, "srt").encode("utf-8"), "application/x-subrip")}
    return await ctx.call("POST", f"/api/videos/{vid}/learning/srt", files=files)


@tool("learning_audio_narxi", "Learning audio narxi (keshdan bepul gaplar bilan).", {**VID, **VOICE}, ["video_id"])
async def t_learning_narx(ctx: Ctx, a: dict):
    p = a.get("provayder") or "openai"
    voice, mood = _voice(ctx, p, a)
    est = await ctx.call("GET", f"/api/videos/{_req(a, 'video_id')}/learning/tts-estimate",
                         params={"provider": p, "voice": voice, "mood": mood})
    return {"provayder": p, "ovoz": voice, **est}


@tool("learning_audio", "PULLIK. Learning audiosini yaratadi; tayyor bo'lgach Learning videosi o'zi yig'iladi (keyin intro ham). Standart provayder openai.",
      {**VID, **VOICE, "korsatma": {"type": "string"}}, ["video_id"])
async def t_learning_audio(ctx: Ctx, a: dict):
    a = {**a, "provayder": a.get("provayder") or "openai"}
    return await _start_audio(ctx, a, f"/api/videos/{_req(a, 'video_id')}/learning/audio")


@tool("learning_intro", "Learning intro videosini (qayta) yaratadi. Learning videosi tayyor bo'lishi kerak.", {
    **VID, "urgusiz": {"type": "boolean", "description": "Talaffuz buzilsa: urg'u belgisisiz yuborish."}}, ["video_id"])
async def t_intro(ctx: Ctx, a: dict):
    return await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/learning/intro",
                          data={"strip_stress": str(bool(a.get("urgusiz"))).lower()})


@tool("video_baza_papkalari", "Telegram 🎬 Video Baza papkalari (faqat super-admin) va kanal sozlamasi.")
async def t_vb_papkalar(ctx: Ctx, a: dict):
    tree, ch = await asyncio.gather(ctx.call("GET", "/api/bot/tree"), ctx.call("GET", "/api/bot/channel"))
    by = {f["id"]: f for f in tree.get("folders") or []}

    def path(fid):
        names, cur = [], fid
        for _ in range(20):
            f = by.get(cur)
            if not f:
                break
            names.insert(0, f["name"])
            cur = f["parent_folder_id"]
        return " / ".join(names)
    return {"bot_ulangan": tree.get("linked"), "kanal": ch.get("channel"),
            "papkalar": [{"id": f["id"], "yol": path(f["id"]), "ota_papka_id": f["parent_folder_id"],
                          "videolar": sum(1 for i in tree.get("items") or [] if i["folder_id"] == f["id"])}
                         for f in tree.get("folders") or []]}


@tool("video_baza_papka_yaratish", "Video Bazada papka ochadi (masalan Implantologiya / Damir Muhammadiyev / 5-modul). "
      "Papka nomlari kanal postlarida heshteg bo'ladi. Shu joyda shu nomli papka bo'lsa, mavjudini qaytaradi.", {
          "nomi": {"type": "string"}, "ota_papka_id": {"type": "string", "description": "Bo'sh - eng yuqori daraja."}},
      ["nomi"])
async def t_vb_papka(ctx: Ctx, a: dict):
    name = _req(a, "nomi")[:80]
    parent = str(a.get("ota_papka_id") or "").strip() or None
    tree = await ctx.call("GET", "/api/bot/tree")
    same = next((f for f in tree.get("folders") or [] if (f["parent_folder_id"] or None) == parent
                 and f["name"].casefold() == name.casefold()), None)
    if same:
        return {"yaratildi": False, "id": same["id"], "nomi": same["name"]}
    made = await ctx.call("POST", "/api/bot/folders", data={"name": name, "parent_id": parent or ""})
    return {"yaratildi": True, "id": made["id"], "nomi": name}


@tool("video_bazaga_albom", "2-10 ta tayyor videoni (masalan bitta modul) Telegram kanaliga BITTA ALBOM qilib yuboradi "
      "(faqat super-admin). FAQAT foydalanuvchi aniq «ha, yubor» desa, tasdiqlandi=true bilan. kutubxonadan_ochirish=true "
      "bo'lsa yuborilgach videolar serverdan o'chadi - buni ham alohida so'rang.", {
          "video_idlar": {"type": "array", "items": {"type": "string"}, "minItems": 2, "maxItems": 10},
          "variant": {"type": "string", "enum": ["final", "subtitled", "original"], "description": "Standart final (o'zbekcha)."},
          "papka_id": {"type": "string", "description": "Video Baza papkasi (video_baza_papkalari dan)."},
          "kutubxonadan_ochirish": {"type": "boolean"}, "tasdiqlandi": {"type": "boolean"}},
      ["video_idlar", "tasdiqlandi"])
async def t_vb_albom(ctx: Ctx, a: dict):
    if a.get("tasdiqlandi") is not True:
        raise ToolError("Telegram'ga yuborishdan oldin foydalanuvchidan aniq tasdiq oling, keyin tasdiqlandi=true bering.")
    ids = [str(x).strip() for x in a.get("video_idlar") or [] if str(x).strip()]
    return await ctx.call("POST", "/api/bot/upload-album", data={
        "video_ids": ",".join(ids), "variant": a.get("variant") or "final", "folder_id": a.get("papka_id") or "",
        "remove_from_library": str(bool(a.get("kutubxonadan_ochirish"))).lower()})


@tool("video_bazadan_qaytarish", "Video Bazadagi darsni (Kutubxonadan o'chirilgan) tiklash arxividan Kutubxonaga "
      "avvalgi holatida qaytaradi: videolar, matn, tarjima, TTS segmentlari, o'sha papkada. Serverda joy egallaydi. "
      "element_id - Video Baza elementi (holatini video_baza_papkalari emas, shu asbobni holat=true bilan tekshiring).", {
          "element_id": {"type": "string"}, "holat": {"type": "boolean", "description": "true - faqat tiklash holatini ko'rsatish."}},
      ["element_id"])
async def t_vb_restore(ctx: Ctx, a: dict):
    item_id = _req(a, "element_id")
    if not a.get("holat"):
        await ctx.call("POST", f"/api/bot/items/{item_id}/restore")
    tree = await ctx.call("GET", "/api/bot/tree")
    it = next((i for i in tree.get("items") or [] if i["id"] == item_id), None)
    if not it:
        raise ToolError("Video Baza elementi topilmadi.")
    return {"nomi": it["title"], "arxiv_bor": it.get("has_archive"), "tiklash": it.get("restore")}


@tool("botga_yuborish", "Tayyor videoni Telegram botga yuboradi (faqat super-admin). FAQAT foydalanuvchi shu chatda aniq "
      "«ha, yubor» desa chaqiring va tasdiqlandi=true bering.", {
          **VID, "trek": {"type": "string", "description": "Bo'sh - asosiy; 'openai'/'aisha'/'learning'."},
          "subtitrli": {"type": "boolean"}, "tasdiqlandi": {"type": "boolean"}}, ["video_id", "tasdiqlandi"])
async def t_bot(ctx: Ctx, a: dict):
    if a.get("tasdiqlandi") is not True:
        raise ToolError("Botga yuborishdan oldin foydalanuvchidan aniq tasdiq oling, keyin tasdiqlandi=true bering.")
    params = {"subtitled": str(bool(a.get("subtitrli"))).lower()}
    if a.get("trek"):
        params["provider"] = a["trek"]
    return await ctx.call("POST", f"/api/videos/{_req(a, 'video_id')}/send-to-bot", params=params)


_SEG_PREFIX = re.compile(r"^Segment \d+ \(indeks \d+\), [\d:.]+–[\d:.]+; ")


def _job_ids(video_id: str) -> list:
    """Shu videoga tegishli barcha TTS ishlari: asosiy audio, Learning, qo'shimcha treklar."""
    out = []
    v = db.fetchone("SELECT tts_job_id FROM videos WHERE id = ?", (video_id,))
    if v and v["tts_job_id"]:
        out.append(("asosiy audio", v["tts_job_id"]))
    lt = db.fetchone("SELECT tts_job_id FROM learning_tracks WHERE video_id = ?", (video_id,))
    if lt and lt["tts_job_id"]:
        out.append(("learning audio", lt["tts_job_id"]))
    for t in db.fetchall("SELECT provider, tts_job_id FROM audio_tracks WHERE video_id = ?", (video_id,)):
        if t["tts_job_id"]:
            out.append((f"qo'shimcha trek ({t['provider']})", t["tts_job_id"]))
    return out


def error_report(video_id: str, samples: int = 5) -> dict:
    """Xatolarni sababi bo'yicha guruhlaydi: har guruhda soni, toifasi va namunaviy segmentlar."""
    jobs, total = [], 0
    for label, jid in _job_ids(video_id):
        job = db.fetchone("SELECT provider, voice, mood, status, error, total_segments, completed_segments, "
                          "created_at, started_at, finished_at FROM tts_jobs WHERE id = ?", (jid,))
        if not job:
            continue
        segs = db.fetchall("SELECT seg_index, start_sec, end_sec, error, error_stage, error_type, error_category, "
                           "attempts, last_api_attempts FROM tts_segments WHERE job_id = ? AND status = 'error' "
                           "ORDER BY seg_index", (jid,))
        groups: dict = {}
        for sg in segs:
            reason = _SEG_PREFIX.sub("", redact(sg["error"] or "sabab yozilmagan"))
            g = groups.setdefault(reason, {"sabab": reason, "toifa": sg["error_category"], "bosqich": sg["error_stage"],
                                           "tur": sg["error_type"], "soni": 0, "namunaviy_segmentlar": []})
            g["soni"] += 1
            if len(g["namunaviy_segmentlar"]) < samples:
                g["namunaviy_segmentlar"].append({"index": sg["seg_index"], "boshlanish": sg["start_sec"],
                                                  "urinishlar": sg["attempts"], "api_urinishlar": sg["last_api_attempts"]})
        total += len(segs)
        if segs or job["error"]:
            jobs.append({"ish": label, "provayder": job["provider"], "ovoz": job["voice"], "holat": job["status"],
                         "ish_xatosi": redact(job["error"]) if job["error"] else None,
                         "segmentlar": f"{job['completed_segments']}/{job['total_segments']}", "xato_segmentlar": len(segs),
                         "boshlangan": job["started_at"], "tugagan": job["finished_at"],
                         "sabablar": sorted(groups.values(), key=lambda g: -g["soni"])})
    return {"jami_xato_segmentlar": total, "ish_xatolari": jobs}


@tool("xatolar", "Videodagi barcha xatolarning TO'LIQ tafsiloti: video xatosi, TTS ishlari (asosiy, Learning, treklar) "
      "bo'yicha xato segmentlar sababi (OpenAI/Aisha javobi, HTTP kodi) bilan guruhlangan, va videoning xato loglari.",
      {**VID, "namuna": {"type": "integer", "minimum": 1, "maximum": 50, "description": "Har sababga nechta namunaviy segment (standart 5)."}},
      ["video_id"])
async def t_xatolar(ctx: Ctx, a: dict):
    vid = _req(a, "video_id")
    v = await _video(ctx, vid)  # egalikni tekshiradi
    rep = error_report(vid, samples=int(a.get("namuna") or 5))
    logs = db.fetchall("SELECT ts, message FROM job_logs WHERE video_id = ? ORDER BY id DESC LIMIT 400", (vid,))
    err_logs = [f"{l['ts']} {redact(l['message'])}" for l in logs
                if re.search(r"(?i)xato|error|fail|exception|rad |http [45]\d\d|toxtadi|to'xtadi", l["message"] or "")][:60]
    lt = v.get("learning_track") or {}
    return {"video": {"holat": v["status"], "xato": v.get("error"), "toxtash_sababi": v.get("blocked_reason"),
                      "tarjima_ogohlantirishlari": (v.get("translation_warnings") or [])[:20],
                      "learning_xatosi": lt.get("error"), "intro_xatosi": lt.get("intro_error"),
                      "subtitr_xatosi": v.get("subtitled_video_error"), "telegram_xatosi": v.get("telegram_send_error")},
            **rep, "xato_loglari": err_logs[::-1]}


@tool("server_loglari", "Serverning oxirgi ogohlantirish/xato loglari (faqat super-admin, faqat o'qish, maxfiy kalitlar yashirilgan) "
      "va barcha videolar bo'yicha oxirgi xato yozuvlari.", {
          "soni": {"type": "integer", "minimum": 1, "maximum": 500, "description": "Nechta yozuv (standart 80)."},
          "qidiruv": {"type": "string", "description": "Faqat shu so'z bor yozuvlar."}})
async def t_server_loglari(ctx: Ctx, a: dict):
    if ctx.user["role"] != "superadmin":
        raise ToolError("Server loglari faqat super-admin uchun.")
    n = int(a.get("soni") or 80)
    q = str(a.get("qidiruv") or "").lower()
    buf = [r for r in list(LOG_BUFFER) if not q or q in r["xabar"].lower() or q in r["manba"].lower()][-n:]
    rows = db.fetchall("SELECT l.ts, l.message, v.original_name FROM job_logs l LEFT JOIN videos v ON v.id = l.video_id "
                       "ORDER BY l.id DESC LIMIT 3000")
    pat = re.compile(r"(?i)xato|error|fail|exception|http [45]\d\d")
    job = [f"{r['ts']} [{(r['original_name'] or '?')[:40]}] {redact(r['message'])}" for r in rows
           if pat.search(r["message"] or "") and (not q or q in (r["message"] or "").lower())][:n]
    import updater
    return {"versiya": updater.APP_VERSION or None,
            "server_xatolari": buf, "server_xatolari_eslatma": "Dastur qayta ishga tushgandan beri (xotirada, oxirgi 500 ta).",
            "video_xato_yozuvlari": job[::-1]}


TOOL_BY_NAME = {t["name"]: t for t in TOOLS}


# --------------------------------------------------------------------------- MCP protokoli

def _rpc_result(mid, result):
    return {"jsonrpc": "2.0", "id": mid, "result": result}


def _rpc_error(mid, code: int, message: str):
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": code, "message": message}}


async def _handle(msg: dict, ctx: Ctx):
    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or "method" not in msg:
        return _rpc_error(msg.get("id") if isinstance(msg, dict) else None, -32600, "Invalid Request")
    method, mid, params = msg["method"], msg.get("id"), msg.get("params") or {}
    if "id" not in msg:  # notification
        return None
    if method == "initialize":
        asked = params.get("protocolVersion")
        return _rpc_result(mid, {
            "protocolVersion": asked if asked in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0],
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            "instructions": INSTRUCTIONS})
    if method == "ping":
        return _rpc_result(mid, {})
    if method == "tools/list":
        return _rpc_result(mid, {"tools": [{k: t[k] for k in ("name", "description", "inputSchema")} for t in TOOLS]})
    if method == "tools/call":
        t = TOOL_BY_NAME.get(params.get("name"))
        if not t:
            return _rpc_error(mid, -32602, f"Noma'lum asbob: {params.get('name')}")
        try:
            data = await t["handler"](ctx, params.get("arguments") or {})
            text = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, indent=1, default=str)
            return _rpc_result(mid, {"content": [{"type": "text", "text": text}], "isError": False})
        except ToolError as e:
            return _rpc_result(mid, {"content": [{"type": "text", "text": f"Xato: {e}"}], "isError": True})
        except Exception as e:  # noqa: BLE001 - agentga tushunarli xato qaytadi
            return _rpc_result(mid, {"content": [{"type": "text", "text": f"Kutilmagan xato: {type(e).__name__}: {e}"}],
                                     "isError": True})
    if method in ("resources/list", "prompts/list"):
        return _rpc_result(mid, {"resources": []} if method == "resources/list" else {"prompts": []})
    return _rpc_error(mid, -32601, f"Method not found: {method}")


@router.post("/mcp")
async def mcp_post(request: Request):
    token = auth.agent_token_from_request(request)
    user = auth.user_from_agent_token(token) if token else None
    if not user:
        return JSONResponse({"detail": "Agent kaliti kerak (Sozlamalar -> Agent (Claude))."}, status_code=401)
    try:
        body = await request.json()
    except ValueError:
        return JSONResponse(_rpc_error(None, -32700, "Parse error"), status_code=400)
    base = str(request.base_url)
    ctx = Ctx(token, user, base)
    if isinstance(body, list):
        out = [r for r in [await _handle(m, ctx) for m in body] if r is not None]
        return JSONResponse(out) if out else Response(status_code=202)
    r = await _handle(body, ctx)
    return JSONResponse(r) if r is not None else Response(status_code=202)


@router.get("/mcp")
async def mcp_get():
    return Response(status_code=405, headers={"Allow": "POST"})


@router.delete("/mcp")
async def mcp_delete():
    return Response(status_code=405, headers={"Allow": "POST"})
