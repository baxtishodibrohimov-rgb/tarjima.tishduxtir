"""
Sozlamalar -> "Dasturni yangilash" (faqat super-admin).

Dastur Docker konteynerida ishlaydi va o'zini o'zi qayta qura olmaydi: yangilashni
serverdagi (host) `deploy/update.sh` skripti bajaradi. Ular umumiy papka orqali gaplashadi:
STORAGE_DIR/update (hostda /opt/tarjima-storage/update):

    request.json  - sayt yozadi: {"mode": "update"|"check", ...}; hostdagi systemd .path uni ko'rib
                    update.sh'ni ishga tushiradi, skript faylni o'chiradi.
    status.json   - skript yozadi: joriy va GitHub'dagi versiya, holat, xabar.
    update.log    - skript logi (oxirgi qatorlari saytda ko'rinadi).
    changes.txt   - skript yozadi: GitHub'da bor, hali o'rnatilmagan commitlar (hash|sana|izoh).
    changed_files.txt - o'zgargan fayllar ro'yxati (git diff --stat).
    last_changes.txt  - oxirgi yangilanishda o'rnatilgan commitlar.
    auto.on       - bor bo'lsa, GitHub'ga push bo'lganda avtomatik yangilanadi. Standart: YO'Q (o'chiq) -
                    yangilash faqat "Hozir yangilash" tugmasi bilan.

Hostdagi taymer har 5 daqiqada GitHub'ni tekshirib, nima yangi kelganini yozib qo'yadi. Yangilash
(tugma yoki yoqilgan bo'lsa avtomatik) paytida yangi image quriladi, baza zaxiralanadi, yangi konteyner ishga tushadi va /health tekshiriladi -
ishlamasa eski konteyner avtomatik qaytariladi.
"""
import json
import os
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request

import auth
from storage import STORAGE_DIR

router = APIRouter()

UPDATE_DIR = STORAGE_DIR / "update"
APP_VERSION = os.environ.get("APP_VERSION", "")
STALE_SECONDS = 10 * 60  # taymer har 2 daqiqada yozadi; 10 daqiqadan eski bo'lsa - o'rnatilmagan/ishlamayapti


def _read_json(name: str):
    try:
        return json.loads((UPDATE_DIR / name).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _log_tail(lines: int = 80) -> str:
    path = UPDATE_DIR / "update.log"
    try:
        with path.open("rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - 64 * 1024))
            data = f.read().decode("utf-8", "replace")
    except OSError:
        return ""
    return "\n".join(data.splitlines()[-lines:])


def _age_seconds(iso: str):
    try:
        t = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    return (datetime.now(timezone.utc) - t).total_seconds()


def _text(name: str, limit: int = 20000) -> str:
    try:
        return (UPDATE_DIR / name).read_text(encoding="utf-8", errors="replace")[-limit:].strip()
    except OSError:
        return ""


def _changes(name: str) -> list:
    out = []
    for line in _text(name).splitlines():
        parts = line.split("|", 2)
        if len(parts) == 3:
            out.append({"hash": parts[0], "date": parts[1], "subject": parts[2]})
    return out


def _last_update():
    try:
        parts = (UPDATE_DIR / "last_update").read_text(encoding="utf-8").strip().split(" ", 2)
    except OSError:
        return None
    if len(parts) < 2:
        return None
    return {"at": parts[0], "version": parts[1], "subject": parts[2] if len(parts) > 2 else ""}


def update_status() -> dict:
    status = _read_json("status.json") or {}
    age = _age_seconds(status.get("checked_at", "")) if status else None
    return {
        "app_version": APP_VERSION,
        "installed": bool(status) and age is not None and age < STALE_SECONDS,
        "status": status,
        "checked_ago_sec": round(age) if age is not None else None,
        "pending_request": _read_json("request.json"),
        "auto": (UPDATE_DIR / "auto.on").exists(),
        "changes": _changes("changes.txt"),
        "changed_files": _text("changed_files.txt"),
        "last_changes": _changes("last_changes.txt"),
        "last_update": _last_update(),
        "log": _log_tail(),
    }


def _write_request(mode: str):
    user = auth.require_superadmin()
    UPDATE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = UPDATE_DIR / "request.json.tmp"
    tmp.write_text(json.dumps({"mode": mode, "by": user["username"],
                               "requested_at": datetime.now(timezone.utc).isoformat()}), encoding="utf-8")
    tmp.replace(UPDATE_DIR / "request.json")


@router.get("/api/admin/update")
async def get_update_status():
    auth.require_superadmin()
    return update_status()


@router.post("/api/admin/update")
async def request_update():
    _write_request("update")
    return {"ok": True, **update_status()}


@router.post("/api/admin/update/check")
async def request_check():
    _write_request("check")
    return {"ok": True, **update_status()}


@router.post("/api/admin/update/auto")
async def set_auto(request: Request):
    auth.require_superadmin()
    body = await request.json()
    if not isinstance(body, dict) or "enabled" not in body:
        raise HTTPException(400, "'enabled' kerak.")
    UPDATE_DIR.mkdir(parents=True, exist_ok=True)
    flag = UPDATE_DIR / "auto.on"
    if body["enabled"]:
        flag.write_text("1", encoding="utf-8")
    else:
        flag.unlink(missing_ok=True)
    return {"ok": True, "auto": flag.exists()}
