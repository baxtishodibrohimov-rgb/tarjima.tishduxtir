"""Bulut -> "Yandex Disk": ochiq (public) havola orqali Yandex Disk papkalarini
ko'rish va kerakli fayllarni Bulutga yuklab olish.

Yandex Disk'ning ochiq API'si ishlatiladi - ochiq havola uchun token/login kerak emas:
  GET /v1/disk/public/resources?public_key=<havola>&path=<ichki yo'l>&limit&offset
      -> {"type": "dir"|"file", "name", "_embedded": {"items": [...], "total"}}
  GET /v1/disk/public/resources/download?public_key=<havola>&path=<yo'l>
      -> {"href": "<vaqtinchalik yuklab olish manzili>"}

Havolalar foydalanuvchi sozlamasida (yandex_public_links) saqlanadi. Yuklab olish
fon navbatida ishlaydi (bir vaqtda 2 ta fayl), har bir fayl yandex_downloads
jadvalida turadi: server qayta ishga tushsa ham .part fayldan (HTTP Range) davom
etadi. Tayyor fayl Bulutda oddiy fayl bo'ladi (video -> kind='video', zip ->
kind='zip', qolganlari -> 'file'), keyin odatdagidek Kutubxonaga o'tkaziladi.
"""
import asyncio
import json
import os
import re
import shutil
import threading
import traceback
from pathlib import Path
from urllib.parse import urlparse

import httpx
from fastapi import APIRouter, Form, HTTPException, Request
from fastapi.responses import RedirectResponse

import auth
import cloud_zip
import database as db
from storage import CLOUD_DIR, UPLOADS_DIR, has_space_for, safe_name

API_BASE = os.environ.get("YANDEX_API_BASE", "https://cloud-api.yandex.net/v1/disk/public/resources")
LINKS_SETTING = "yandex_public_links"
PARALLEL_DOWNLOADS = 2
MAX_FILES_PER_REQUEST = 2000
PAGE_LIMIT = 500
ATTEMPTS = 6
COPY_CHUNK = 1024 * 1024

_ALLOWED_HOSTS = re.compile(r"^(disk\.yandex\.[a-z]{2,3}|disk\.360\.yandex\.[a-z]{2,3}|yadi\.sk)$", re.I)

router = APIRouter(prefix="/api/yandex")

_queue: asyncio.Queue = None
_workers: list = []
_cancel: set = set()


# ---------------------------------------------------------------------------
#                               HAVOLALAR
# ---------------------------------------------------------------------------

def normalize_link(url: str) -> str:
    url = (url or "").strip()
    if url and "://" not in url:
        url = "https://" + url
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not _ALLOWED_HOSTS.match(parsed.hostname or ""):
        raise HTTPException(400, "Bu Yandex Disk ochiq havolasi emas (masalan: https://disk.yandex.ru/d/...).")
    return url


def get_links(owner_id: str) -> list:
    try:
        links = json.loads(db.get_user_setting(owner_id, LINKS_SETTING) or "[]")
    except (TypeError, ValueError):
        links = []
    return [l for l in links if isinstance(l, dict) and l.get("id") and l.get("url")]


def _save_links(owner_id: str, links: list):
    db.set_user_setting(owner_id, LINKS_SETTING, json.dumps(links, ensure_ascii=False))


def _link(owner_id: str, link_id: str) -> dict:
    for l in get_links(owner_id):
        if l["id"] == link_id:
            return l
    raise HTTPException(404, "Bunday Yandex Disk havolasi topilmadi.")


# ---------------------------------------------------------------------------
#                               YANDEX API
# ---------------------------------------------------------------------------

def _api_error(resp: httpx.Response) -> HTTPException:
    try:
        data = resp.json()
        msg = data.get("description") or data.get("message") or data.get("error") or resp.text[:200]
    except ValueError:
        msg = resp.text[:200]
    if resp.status_code == 404:
        return HTTPException(404, f"Yandex Disk: papka yoki fayl topilmadi (havola o'chirilgan bo'lishi mumkin). {msg}")
    if resp.status_code == 403:
        return HTTPException(400, f"Yandex Disk ruxsat bermadi: {msg}")
    return HTTPException(502, f"Yandex Disk xatosi (HTTP {resp.status_code}): {msg}")


def _item_public(it: dict) -> dict:
    name = it.get("name") or ""
    is_dir = it.get("type") == "dir"
    return {
        "name": name, "path": it.get("path") or "", "type": "dir" if is_dir else "file",
        "size": int(it.get("size") or 0), "modified": it.get("modified"),
        "kind": "dir" if is_dir else ("zip" if name.lower().endswith(".zip") else cloud_zip.entry_kind(name)),
    }


async def list_dir(client: httpx.AsyncClient, public_key: str, path: str = "") -> dict:
    """Bitta papkaning to'liq ro'yxati (sahifalab). Havola bitta faylga bo'lsa -
    o'sha fayl ro'yxatning yagona elementi bo'ladi (path = "")."""
    items, offset, info = [], 0, None
    while True:
        params = {"public_key": public_key, "limit": PAGE_LIMIT, "offset": offset, "sort": "name"}
        if path and path != "/":
            params["path"] = path
        resp = await client.get(API_BASE, params=params)
        if resp.status_code != 200:
            raise _api_error(resp)
        data = resp.json()
        if info is None:
            info = {"name": data.get("name") or "Yandex Disk", "type": data.get("type") or "dir"}
        if data.get("type") != "dir":
            single = _item_public(data)
            single["path"] = path if path and path != "/" else ""
            return {**info, "items": [single]}
        embedded = data.get("_embedded") or {}
        page = embedded.get("items") or []
        items.extend(_item_public(it) for it in page)
        total = int(embedded.get("total") or 0)
        offset += len(page)
        if not page or offset >= total:
            break
    items.sort(key=lambda i: (i["type"] != "dir", i["name"].lower()))
    return {**info, "items": items}


SIZE_MAX_FOLDERS = 5000
_size_sem = asyncio.Semaphore(6)
_inflight: dict = {}
_precompute_tasks: dict = {}


def cached_size(public_key: str, path: str):
    r = db.fetchone("SELECT size, files, folders, computed_at FROM yandex_sizes WHERE public_key = ? AND path = ?",
                    (public_key, path or ""))
    if not r:
        return None
    return {"size": r["size"], "files": r["files"], "folders": r["folders"], "partial": False,
            "computed_at": r["computed_at"]}


def cached_sizes_for(public_key: str, paths: list) -> dict:
    if not paths:
        return {}
    out = {}
    for i in range(0, len(paths), 500):
        part = paths[i:i + 500]
        rows = db.fetchall(f"SELECT path, size, files, folders, computed_at FROM yandex_sizes WHERE public_key = ? "
                           f"AND path IN ({','.join('?' * len(part))})", [public_key] + part)
        for r in rows:
            out[r["path"]] = {"size": r["size"], "files": r["files"], "folders": r["folders"], "partial": False,
                              "computed_at": r["computed_at"]}
    return out


def _store_size(public_key: str, path: str, result: dict):
    db.execute("INSERT INTO yandex_sizes (public_key, path, size, files, folders, computed_at) VALUES (?, ?, ?, ?, ?, ?) "
               "ON CONFLICT(public_key, path) DO UPDATE SET size = excluded.size, files = excluded.files, "
               "folders = excluded.folders, computed_at = excluded.computed_at",
               (public_key, path or "", result["size"], result["files"], result["folders"], db.now()))


def forget_sizes(public_key: str, path: str = ""):
    """Shu papka, uning ichidagilari va ota-papkalarining saqlangan hajmini o'chiradi."""
    path = path or ""
    if not path:
        db.execute("DELETE FROM yandex_sizes WHERE public_key = ?", (public_key,))
        return
    db.execute("DELETE FROM yandex_sizes WHERE public_key = ? AND (path = ? OR path LIKE ?)",
               (public_key, path, path.rstrip("/") + "/%"))
    parent = path.rstrip("/")
    while parent:
        parent = parent.rsplit("/", 1)[0]
        db.execute("DELETE FROM yandex_sizes WHERE public_key = ? AND path = ?", (public_key, parent))


async def dir_size(client: httpx.AsyncClient, public_key: str, path: str = "", _budget: dict = None) -> dict:
    """{"size", "files", "folders", "partial"} - papka ichidagi hamma narsa bilan.
    Yandex API papka hajmini bermaydi - ichidagilar yig'ib hisoblanadi. Natija (har bir
    ichki papkaniki ham) bazaga yoziladi va qayta so'ralmaydi: faqat foydalanuvchi
    "Qayta hisoblash"ni bossa (forget_sizes) yangidan hisoblanadi."""
    path = path or ""
    cached = cached_size(public_key, path)
    if cached:
        return cached
    key = (public_key, path)
    if key in _inflight:
        return await asyncio.shield(_inflight[key])
    task = asyncio.ensure_future(_compute_dir_size(client, public_key, path, _budget))
    _inflight[key] = task
    try:
        return await asyncio.shield(task)
    finally:
        if task.done():
            _inflight.pop(key, None)
        else:
            task.add_done_callback(lambda _t: _inflight.pop(key, None))


async def _compute_dir_size(client, public_key: str, path: str, _budget: dict = None) -> dict:
    budget = _budget if _budget is not None else {"folders": SIZE_MAX_FOLDERS}
    budget["folders"] -= 1
    async with _size_sem:
        listing = await list_dir(client, public_key, path)
    result = {"size": 0, "files": 0, "folders": 0, "partial": False}
    subdirs = []
    for it in listing["items"]:
        if it["type"] == "dir":
            result["folders"] += 1
            subdirs.append(it["path"])
        else:
            result["size"] += it["size"]
            result["files"] += 1
    if subdirs and budget["folders"] <= 0:
        result["partial"] = True
    elif subdirs:
        for sub in await asyncio.gather(*(dir_size(client, public_key, p, budget) for p in subdirs)):
            for k in ("size", "files", "folders"):
                result[k] += sub[k]
            result["partial"] = result["partial"] or sub["partial"]
    if not result["partial"]:
        _store_size(public_key, path, result)
        result["computed_at"] = db.now()
    return result


def start_precompute(public_key: str):
    """Havola qo'shilganda butun diskning hajmini fonda bir marta hisoblab qo'yadi."""
    old = _precompute_tasks.get(public_key)
    if old and not old.done():
        return

    async def run():
        try:
            async with _client() as client:
                await dir_size(client, public_key, "")
        except Exception:
            traceback.print_exc()

    _precompute_tasks[public_key] = asyncio.ensure_future(run())


async def collect_files(client: httpx.AsyncClient, public_key: str, chosen: list) -> list:
    """Tanlangan fayl va papkalar -> fayllar ro'yxati (papkalar ichma-ich ochiladi)."""
    files, seen = [], set()

    async def walk(path: str):
        listing = await list_dir(client, public_key, path)
        for it in listing["items"]:
            if len(files) > MAX_FILES_PER_REQUEST:
                return
            if it["type"] == "dir":
                await walk(it["path"])
            elif it["path"] not in seen:
                seen.add(it["path"])
                files.append(it)

    for c in chosen:
        path = (c.get("path") or "")
        if c.get("type") == "dir":
            await walk(path)
        elif path not in seen:
            seen.add(path)
            files.append({"path": path, "name": c.get("name") or Path(path).name or "file",
                          "size": int(c.get("size") or 0)})
        if len(files) > MAX_FILES_PER_REQUEST:
            raise HTTPException(400, f"Bir martada ko'pi bilan {MAX_FILES_PER_REQUEST} ta fayl tanlash mumkin.")
    return files


async def download_href(client: httpx.AsyncClient, public_key: str, path: str) -> str:
    params = {"public_key": public_key}
    if path and path != "/":
        params["path"] = path
    resp = await client.get(API_BASE + "/download", params=params)
    if resp.status_code != 200:
        raise _api_error(resp)
    href = resp.json().get("href")
    if not href:
        raise HTTPException(502, "Yandex Disk yuklab olish manzilini bermadi.")
    return href


def _client(**kw) -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=httpx.Timeout(60, read=300), follow_redirects=True, **kw)


# ---------------------------------------------------------------------------
#                               ENDPOINTLAR
# ---------------------------------------------------------------------------

@router.get("/links")
async def links_endpoint():
    return get_links(auth.current_user_id())


@router.post("/links")
async def add_link_endpoint(url: str = Form(...), name: str = Form("")):
    owner_id = auth.current_user_id()
    url = normalize_link(url)
    links = get_links(owner_id)
    for l in links:
        if l["url"] == url:
            return l
    if links:
        raise HTTPException(409, "Avval saqlangan havolani o'chiring, keyin yangisini qo'shing.")
    async with _client() as client:
        listing = await list_dir(client, url)
    link = {"id": db.new_id(), "url": url, "name": (name or "").strip()[:100] or listing["name"]}
    links.append(link)
    _save_links(owner_id, links)
    start_precompute(url)
    return link


@router.post("/links/{link_id}/rename")
async def rename_link_endpoint(link_id: str, name: str = Form(...)):
    owner_id = auth.current_user_id()
    links = get_links(owner_id)
    for l in links:
        if l["id"] == link_id and name.strip():
            l["name"] = name.strip()[:100]
            _save_links(owner_id, links)
            return l
    raise HTTPException(404, "Bunday Yandex Disk havolasi topilmadi.")


@router.delete("/links/{link_id}")
async def delete_link_endpoint(link_id: str):
    owner_id = auth.current_user_id()
    links = get_links(owner_id)
    removed = [l for l in links if l["id"] == link_id]
    _save_links(owner_id, [l for l in links if l["id"] != link_id])
    for l in removed:
        task = _precompute_tasks.pop(l["url"], None)
        if task and not task.done():
            task.cancel()
        forget_sizes(l["url"])
    return {"ok": True}


@router.get("/list")
async def list_endpoint(link_id: str, path: str = ""):
    link = _link(auth.current_user_id(), link_id)
    async with _client() as client:
        listing = await list_dir(client, link["url"], path)
    # Saqlangan papka hajmlari ro'yxatning o'zida keladi - qayta so'rash shart emas.
    sizes = cached_sizes_for(link["url"], [it["path"] for it in listing["items"] if it["type"] == "dir"])
    for it in listing["items"]:
        if it["type"] == "dir" and it["path"] in sizes:
            it["dir_size"] = sizes[it["path"]]
    if not cached_size(link["url"], ""):
        start_precompute(link["url"])
    return {"link": link, "path": path, **listing}


@router.get("/size")
async def size_endpoint(link_id: str, path: str = "", refresh: bool = False):
    """Papkaning to'liq hajmi (ichma-ich hamma fayllar). Bir marta hisoblanib bazada
    saqlanadi; refresh=1 - shu papka (ichidagilari bilan) qaytadan hisoblanadi."""
    link = _link(auth.current_user_id(), link_id)
    if refresh:
        forget_sizes(link["url"], path)
    async with _client() as client:
        return await dir_size(client, link["url"], path)


@router.get("/direct")
async def direct_endpoint(link_id: str, path: str = ""):
    """Faylni Bulutga emas, to'g'ridan-to'g'ri qurilmaga yuklab olish (Yandex manziliga yo'naltiradi)."""
    link = _link(auth.current_user_id(), link_id)
    async with _client() as client:
        href = await download_href(client, link["url"], path)
    return RedirectResponse(href, status_code=302)


@router.post("/download")
async def download_endpoint(request: Request):
    """Body: {"link_id": "...", "items": [{"path", "type": "dir"|"file", "name", "size"}]}
    Tanlangan fayllar (papkalar ichidagilari bilan) Bulutga yuklash navbatiga qo'yiladi."""
    user = auth.current_user()
    body = await request.json()
    link = _link(user["id"], body.get("link_id") or "")
    chosen = [c for c in (body.get("items") or []) if isinstance(c, dict)]
    if not chosen:
        raise HTTPException(400, "Yuklash uchun fayl yoki papka tanlanmagan.")
    async with _client() as client:
        files = await collect_files(client, link["url"], chosen)
    active = {r["path"] for r in db.fetchall(
        "SELECT path FROM yandex_downloads WHERE owner_id = ? AND public_key = ? "
        "AND status IN ('queued', 'downloading')", (user["id"], link["url"]))}
    files = [f for f in files if f["path"] not in active]
    if not files:
        raise HTTPException(400, "Tanlangan fayllar allaqachon yuklanmoqda yoki papka bo'sh.")
    total = sum(f["size"] for f in files)
    pending = db.fetchone("SELECT COALESCE(SUM(size - downloaded), 0) n FROM yandex_downloads "
                          "WHERE owner_id = ? AND status IN ('queued', 'downloading')", (user["id"],))["n"] or 0
    if not has_space_for(total + pending) or not auth.has_user_space(total + pending, user):
        raise HTTPException(400, f"Joy yetarli emas: {total / 1024 ** 3:.2f} GB kerak.")
    ids = []
    for f in files:
        did = db.new_id()
        db.execute("INSERT INTO yandex_downloads (id, owner_id, link_name, public_key, path, name, size, "
                   "downloaded, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 'queued', ?, ?)",
                   (did, user["id"], link["name"], link["url"], f["path"], f["name"], f["size"], db.now(), db.now()))
        ids.append(did)
    for did in ids:
        _enqueue(did)
    return {"ok": True, "count": len(ids), "total_size": total}


def _download_public(r: dict) -> dict:
    return {k: r[k] for k in ("id", "link_name", "path", "name", "size", "downloaded", "status", "error",
                              "cloud_file_id", "created_at", "updated_at")}


@router.get("/downloads")
async def downloads_endpoint():
    rows = db.fetchall("SELECT * FROM yandex_downloads WHERE owner_id = ? ORDER BY created_at ASC, rowid ASC",
                       (auth.current_user_id(),))
    return [_download_public(r) for r in rows]


@router.post("/downloads/{download_id}/retry")
async def retry_download_endpoint(download_id: str):
    r = _own_download(download_id)
    if r["status"] not in ("error", "cancelled"):
        raise HTTPException(400, "Bu yuklash xato bilan tugamagan.")
    db.execute("UPDATE yandex_downloads SET status = 'queued', error = NULL, updated_at = ? WHERE id = ?",
               (db.now(), download_id))
    _enqueue(download_id)
    return {"ok": True}


@router.delete("/downloads/{download_id}")
async def cancel_download_endpoint(download_id: str):
    """Navbatdagi/jarayondagi yuklashni to'xtatadi, tugaganini ro'yxatdan olib tashlaydi
    (Bulutga tushgan fayl o'chmaydi)."""
    r = _own_download(download_id)
    if r["status"] in ("queued", "downloading"):
        _cancel.add(download_id)
        db.execute("UPDATE yandex_downloads SET status = 'cancelled', updated_at = ? WHERE id = ?",
                   (db.now(), download_id))
        if r["status"] == "queued":
            _part_path(download_id).unlink(missing_ok=True)
    else:
        _part_path(download_id).unlink(missing_ok=True)
        db.execute("DELETE FROM yandex_downloads WHERE id = ?", (download_id,))
    return {"ok": True}


@router.delete("/downloads")
async def clear_finished_endpoint():
    owner_id = auth.current_user_id()
    for r in db.fetchall("SELECT id FROM yandex_downloads WHERE owner_id = ? AND status IN ('done', 'cancelled', 'error')",
                         (owner_id,)):
        _part_path(r["id"]).unlink(missing_ok=True)
    db.execute("DELETE FROM yandex_downloads WHERE owner_id = ? AND status IN ('done', 'cancelled', 'error')",
               (owner_id,))
    return {"ok": True}


def _own_download(download_id: str) -> dict:
    r = db.fetchone("SELECT * FROM yandex_downloads WHERE id = ? AND owner_id = ?",
                    (download_id, auth.current_user_id()))
    if not r:
        raise HTTPException(404, "Yuklash topilmadi.")
    return r


# ---------------------------------------------------------------------------
#                               FON NAVBATI
# ---------------------------------------------------------------------------

def _part_path(download_id: str) -> Path:
    return UPLOADS_DIR / f"yandex_{download_id}.part"


def _enqueue(download_id: str):
    _cancel.discard(download_id)
    if _queue is not None:
        _queue.put_nowait(download_id)


def start():
    """Server ishga tushganda: ishchilar va yarimda qolgan yuklashlar."""
    global _queue
    if _queue is None:
        _queue = asyncio.Queue()
        for _ in range(PARALLEL_DOWNLOADS):
            _workers.append(asyncio.create_task(_worker()))
    db.execute("UPDATE yandex_downloads SET status = 'queued' WHERE status = 'downloading'")
    for r in db.fetchall("SELECT id FROM yandex_downloads WHERE status = 'queued' ORDER BY created_at ASC, rowid ASC"):
        _queue.put_nowait(r["id"])


async def _worker():
    while True:
        download_id = await _queue.get()
        try:
            await run_download(download_id)
        except Exception:
            traceback.print_exc()
        finally:
            _queue.task_done()


def _update(download_id: str, **fields):
    sets = ", ".join(f"{k} = ?" for k in fields)
    db.execute(f"UPDATE yandex_downloads SET {sets}, updated_at = ? WHERE id = ?",
               list(fields.values()) + [db.now(), download_id])


class _Cancelled(Exception):
    pass


async def run_download(download_id: str, client: httpx.AsyncClient = None):
    r = db.fetchone("SELECT * FROM yandex_downloads WHERE id = ?", (download_id,))
    if not r or r["status"] != "queued" or download_id in _cancel:
        return
    _update(download_id, status="downloading", error=None)
    part = _part_path(download_id)
    own_client = client is None
    client = client or _client()
    last_error = None
    try:
        for attempt in range(ATTEMPTS):
            try:
                await _fetch_to_part(client, r, part)
                last_error = None
                break
            except _Cancelled:
                part.unlink(missing_ok=True)
                return
            except HTTPException as e:
                last_error = e.detail
                if e.status_code in (400, 404):
                    break
            except (httpx.HTTPError, OSError) as e:
                last_error = f"{type(e).__name__}: {e}"
            if attempt < ATTEMPTS - 1:
                await asyncio.sleep(min(5 * 2 ** attempt, 120))
        if last_error:
            _update(download_id, status="error", error=str(last_error)[:500])
            return
        try:
            cloud_id, kind, dest_path = await asyncio.to_thread(_finish, r, part)
        except Exception as e:
            traceback.print_exc()
            _update(download_id, status="error", error=f"Bulutga saqlab bo'lmadi: {type(e).__name__}: {e}"[:500])
            return
        # Fayl Bulutda - holat darhol "done". Thumbnail/zip tahlili orqada ishlaydi:
        # katta videoda ffmpeg sekin bo'lsa ham yuklash 100% da "qotib" turmaydi.
        _update(download_id, status="done", cloud_file_id=cloud_id, downloaded=r["size"] or _cloud_size(cloud_id))
        _spawn_post_process(cloud_id, kind, dest_path)
    except Exception as e:
        # Kutilmagan xato qatorni abadiy "downloading" holatida qoldirmasin.
        traceback.print_exc()
        _update(download_id, status="error", error=f"{type(e).__name__}: {e}"[:500])
    finally:
        _cancel.discard(download_id)
        if own_client:
            await client.aclose()


def _cloud_size(cloud_id: str) -> int:
    f = db.fetchone("SELECT file_size FROM cloud_files WHERE id = ?", (cloud_id,))
    return int(f["file_size"]) if f else 0


async def _fetch_to_part(client: httpx.AsyncClient, r: dict, part: Path):
    href = await download_href(client, r["public_key"], r["path"])
    have = part.stat().st_size if part.exists() else 0
    size = int(r["size"] or 0)
    if size and have >= size:
        return
    headers = {"Range": f"bytes={have}-"} if have else {}
    async with client.stream("GET", href, headers=headers) as resp:
        if resp.status_code == 416 and have:
            return
        if resp.status_code not in (200, 206):
            raise httpx.HTTPStatusError(f"HTTP {resp.status_code}", request=resp.request, response=resp)
        if resp.status_code == 200:
            have = 0  # server Range'ni qo'llamadi - boshidan
        mode = "ab" if have else "wb"
        last_saved = have
        with part.open(mode) as out:
            async for chunk in resp.aiter_bytes(COPY_CHUNK):
                if r["id"] in _cancel:
                    raise _Cancelled()
                if size and have + len(chunk) > size:
                    chunk = chunk[:size - have]
                out.write(chunk)
                have += len(chunk)
                if size and have >= size:
                    break  # hammasi keldi - server ulanishni yopishini kutmaymiz
                if have - last_saved >= 8 * COPY_CHUNK:
                    last_saved = have
                    _update(r["id"], downloaded=have)
    _update(r["id"], downloaded=have)
    if size and have < size:
        raise httpx.ReadError(f"Fayl to'liq kelmadi ({have} / {size} bayt)")


def _finish(r: dict, part: Path):
    """.part faylni Bulutga ko'chiradi va cloud_files'ga yozadi (tez qism)."""
    name = cloud_zip.bulut_name(r["path"]) if r["path"] else safe_name(r["name"])
    kind = "zip" if name.lower().endswith(".zip") else cloud_zip.entry_kind(name)
    cloud_id = db.new_id()
    dest_dir = CLOUD_DIR / cloud_id
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_path = dest_dir / name
    shutil.move(str(part), str(dest_path))
    db.execute("INSERT INTO cloud_files (id, kind, original_name, filename, path, file_size, created_at, owner_id) "
               "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
               (cloud_id, kind, name, dest_path.name, str(dest_path), dest_path.stat().st_size, db.now(),
                r["owner_id"]))
    return cloud_id, kind, dest_path


_post_tasks: set = set()
_post_lock = threading.Lock()  # ffmpeg/zip tahlili bittadan - CPU'ni bo'g'masin


def _post_process(cloud_id: str, kind: str, dest_path: Path):
    import app  # aylana importdan qochish uchun (thumbnail yordamchisi app.py'da)
    with _post_lock:
        if kind == "video":
            app._generate_cloud_thumbnail(cloud_id, dest_path.parent, dest_path)
        elif kind == "zip":
            cloud_zip.on_zip_added(cloud_id, dest_path)


async def _run_post_process(cloud_id: str, kind: str, dest_path: Path):
    try:
        await asyncio.to_thread(_post_process, cloud_id, kind, dest_path)
    except Exception:
        traceback.print_exc()


def _spawn_post_process(cloud_id: str, kind: str, dest_path: Path):
    if kind not in ("video", "zip"):
        return
    t = asyncio.create_task(_run_post_process(cloud_id, kind, dest_path))
    _post_tasks.add(t)
    t.add_done_callback(_post_tasks.discard)
