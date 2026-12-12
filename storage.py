"""
Persistent storage layout.

Barcha doimiy ma'lumot STORAGE_DIR ichida saqlanadi. Production'da u Oracle
Cloud'dagi 180 GB doimiy volume ichidagi papka bo'lishi kerak. Source-kod
papkasiga hech narsa yozilmaydi.
"""
import os
import shutil
from pathlib import Path

STORAGE_DIR = Path(os.environ.get("STORAGE_DIR", "./storage")).resolve()

DB_DIR = STORAGE_DIR / "database"
VIDEOS_DIR = STORAGE_DIR / "videos"
CHUNKS_DIR = STORAGE_DIR / "chunks"
RESULTS_DIR = STORAGE_DIR / "results"
TTS_DIR = STORAGE_DIR / "tts"
UPLOADS_DIR = STORAGE_DIR / "uploads"
SPLIT_DIR = STORAGE_DIR / "split_tmp"
CLOUD_DIR = STORAGE_DIR / "cloud"

for d in (DB_DIR, VIDEOS_DIR, CHUNKS_DIR, RESULTS_DIR, TTS_DIR, UPLOADS_DIR, SPLIT_DIR, CLOUD_DIR):
    d.mkdir(parents=True, exist_ok=True)

DB_PATH = DB_DIR / "app.db"
SECRET_KEY_PATH = DB_DIR / ".secret_key"

# ---------------------------------------------------------------------------
# Konfiguratsiya (environment variable orqali boshqariladi)
# ---------------------------------------------------------------------------
CHUNK_SECONDS = int(os.environ.get("CHUNK_SECONDS", "300"))
MAX_WHISPER_CONCURRENCY = int(os.environ.get("MAX_WHISPER_CONCURRENCY", "4"))
MAX_ACTIVE_VIDEO_JOBS = int(os.environ.get("MAX_ACTIVE_VIDEO_JOBS", "1"))
MAX_ACTIVE_TTS_JOBS = int(os.environ.get("MAX_ACTIVE_TTS_JOBS", "1"))
MAX_UPLOAD_SIZE = int(os.environ.get("MAX_UPLOAD_SIZE", str(50 * 1024 * 1024 * 1024)))  # 50 GB
# Serverning umumiy hovuzi 180 GB. Har bir hisob kvotasi auth.py orqali
# alohida tekshiriladi (super-admin 95 GB, oddiy foydalanuvchi 10 GB).
STORAGE_LIMIT = int(os.environ.get("STORAGE_LIMIT", str(180 * 1024 * 1024 * 1024)))
REPETITION_THRESHOLD = int(os.environ.get("REPETITION_THRESHOLD", "3"))
UPLOAD_CHUNK_SIZE = int(os.environ.get("UPLOAD_CHUNK_SIZE", str(8 * 1024 * 1024)))
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "")  # bo'sh bo'lsa himoya o'chirilgan

# Birinchi ishga tushishda super-admin hisobini yaratish uchun. Keyin parol
# PBKDF2 hash ko'rinishida bazada saqlanadi va sayt HttpOnly cookie-session bilan
# himoyalanadi (brauzerning native HTTP Basic Auth oynasi ishlatilmaydi).
APP_USERNAME = os.environ.get("APP_USERNAME", "")
APP_PASSWORD = os.environ.get("APP_PASSWORD", "")
# Tashqi tizim /api/public/incoming-video orqali Bulut'ga video yuborishi uchun kalit.
DARSLIK_API_KEY = os.environ.get("DARSLIK_API_KEY", "")

# Idea Flow boti (ideaflow_bot.py) - shaxsiy produktivlik va bilim bazasi.
# Token berilmasa bot ishga tushmaydi. "Bot" bo'limi videolarni shu bot orqali
# mahalliy Bot API serverga yuklaydi; bitta bot ikki serverda bir vaqtda
# ishlasa xabarlar yo'qolishi mumkin, shuning uchun LOCAL_BOT_API_URL berilgan
# bo'lsa bot ham o'sha server orqali ishlaydi.
IDEA_BOT_TOKEN = os.environ.get("IDEA_BOT_TOKEN", "")
IDEA_BOT_API_URL = (os.environ.get("IDEA_BOT_API_URL") or os.environ.get("LOCAL_BOT_API_URL")
                    or "https://api.telegram.org")

# Telegram'ga videoning O'ZINI (havola emas) yuborish uchun - o'z-o'zini
# joylashtirgan (self-hosted) Bot API server orqali, chunki oddiy
# api.telegram.org 50 MB bilan cheklaydi, bu server esa 2 GB gacha ruxsat beradi.
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
LOCAL_BOT_API_URL = os.environ.get("LOCAL_BOT_API_URL", "http://telegram-bot-api.railway.internal:8081")

# Kiruvchi videolarni ("Bulut"ga avtomatik yuklash) qabul qiladigan bot - ATAYLAB
# yuqoridagi TELEGRAM_BOT_TOKEN'dan ALOHIDA bot bo'lishi shart. Sabab: Telegram'da
# bitta bot tokenini bir vaqtning o'zida faqat bitta tizim getUpdates orqali
# "tinglashi" mumkin - agar shu tokenni boshqa tashqi tizim (masalan Idea Flow) ham
# kuzatayotgan bo'lsa, ikkalasi xabarlarni bir-biridan tortishib, ikkalasi ham
# ishonchsiz ishlab qolishi mumkin.
INBOUND_BOT_TOKEN = os.environ.get("INBOUND_BOT_TOKEN", "")

# Video -> Matn bosqichida tanlash mumkin bo'lgan Whisper til kodlari ("" = avtomatik
# aniqlash). OpenAI Whisper qo'llaydigan ISO-639-1 kodlari - frontend shu ro'yxatdan
# tanlov ko'rsatadi, backend esa har bir so'rovda shu ro'yxat bilan tekshiradi.
TRANSCRIBE_LANGUAGES = [
    ("", "Avtomatik aniqlash"),
    ("uz", "O'zbekcha"),
    ("ru", "Ruscha"),
    ("en", "Inglizcha"),
    ("it", "Italyancha"),
    ("de", "Nemischa"),
    ("fr", "Fransuzcha"),
    ("es", "Ispancha"),
    ("tr", "Turkcha"),
    ("ar", "Arabcha"),
    ("ko", "Koreyscha"),
    ("ja", "Yaponcha"),
]
TRANSCRIBE_LANGUAGE_CODES = {code for code, _ in TRANSCRIBE_LANGUAGES}
TRANSCRIBE_LANGUAGE_LABELS = dict(TRANSCRIBE_LANGUAGES)


def disk_usage() -> dict:
    """STORAGE_DIR joylashgan diskning umumiy holati + biz egallagan hajm."""
    total, used, free = shutil.disk_usage(STORAGE_DIR)
    our_usage = 0
    for d in (VIDEOS_DIR, CHUNKS_DIR, RESULTS_DIR, TTS_DIR, UPLOADS_DIR, CLOUD_DIR):
        for p in d.rglob("*"):
            if p.is_file():
                try:
                    our_usage += p.stat().st_size
                except OSError:
                    pass
    return {
        "disk_total": total,
        "disk_used": used,
        "disk_free": free,
        "app_usage": our_usage,
        "storage_limit": STORAGE_LIMIT,
    }


def has_space_for(extra_bytes: int) -> bool:
    usage = disk_usage()
    if usage["app_usage"] + extra_bytes > STORAGE_LIMIT:
        return False
    if extra_bytes > usage["disk_free"] - (1024 * 1024 * 1024):  # 1GB xavfsizlik zaxirasi
        return False
    return True


MAX_NAME_BYTES = 200  # Linux chegarasi 255 bayt; kirill harfi 2 bayt oladi


def fit_name(name: str, max_bytes: int = MAX_NAME_BYTES) -> str:
    """Juda uzun nomni kengaytmasini saqlagan holda baytlar bo'yicha qisqartiradi
    (aks holda diskka yozishda "File name too long" xatosi chiqadi)."""
    if len(name.encode("utf-8")) <= max_bytes:
        return name
    stem, dot, ext = name.rpartition(".")
    if not dot or not stem or len(ext.encode("utf-8")) > 16:
        stem, ext = name, ""
    ext = ("." + ext) if ext else ""
    budget = max_bytes - len(ext.encode("utf-8")) - 1
    short = stem.encode("utf-8")[:budget].decode("utf-8", "ignore").rstrip(" .-_")
    return (short or "file") + ext


def safe_name(name: str) -> str:
    """Path traversal himoyasi - faqat fayl nomini oladi, kataloglarni olib tashlaydi."""
    name = Path(name or "file").name
    name = name.replace("..", "_")
    return fit_name(name) if name else "file"
