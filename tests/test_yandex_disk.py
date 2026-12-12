"""Bulut -> Yandex Disk: ochiq havola, papkalarni ko'rish, Bulutga yuklab olish.

Haqiqiy Yandex o'rniga httpx.MockTransport bilan soxta API ishlatiladi."""
import asyncio
import io
import json
import zipfile
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

import app as app_module
import auth
import database as db
import yandex_disk

LINK = "https://disk.yandex.ru/d/AbCdEf123"
DL_HOST = "https://downloader.disk.yandex.ru"

ZIP_BYTES = io.BytesIO()
with zipfile.ZipFile(ZIP_BYTES, "w") as _zf:
    _zf.writestr("a.txt", "salom")
ZIP_BYTES = ZIP_BYTES.getvalue()

FILES = {
    "/1-modul/1-dars.mp4": b"V" * 3000,
    "/1-modul/izoh.txt": b"matn",
    "/1-modul/ichki/qoshimcha.srt": b"1\n00:00:00,000 --> 00:00:01,000\nHi\n",
    "/arxiv.zip": ZIP_BYTES,
}
DIRS = {"/": ["/1-modul", "/arxiv.zip"], "/1-modul": ["/1-modul/1-dars.mp4", "/1-modul/izoh.txt", "/1-modul/ichki"],
        "/1-modul/ichki": ["/1-modul/ichki/qoshimcha.srt"]}
STATE = {"range_requests": [], "fail_once": set(), "page_requests": 0}


def _resource(path):
    name = path.rsplit("/", 1)[-1] or "Kurs"
    if path in DIRS:
        return {"type": "dir", "name": name, "path": path}
    return {"type": "file", "name": name, "path": path, "size": len(FILES[path])}


def handler(request: httpx.Request) -> httpx.Response:
    url = str(request.url)
    q = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
    if url.startswith(DL_HOST):
        path = q["p"]
        data = FILES[path]
        rng = request.headers.get("range")
        if path in STATE["fail_once"]:
            STATE["fail_once"].discard(path)
            return httpx.Response(200, content=data[:1000], headers={"content-length": str(len(data))})
        if rng:
            STATE["range_requests"].append(rng)
            start = int(rng.split("=")[1].rstrip("-"))
            return httpx.Response(206, content=data[start:])
        return httpx.Response(200, content=data)
    if q.get("public_key") not in (LINK, LINK + "/single"):
        return httpx.Response(404, json={"description": "Resource not found."})
    if q.get("public_key") == LINK + "/single":
        if urlparse(url).path.endswith("/download"):
            return httpx.Response(200, json={"href": f"{DL_HOST}/get?p=/arxiv.zip"})
        return httpx.Response(200, json={"type": "file", "name": "arxiv.zip", "size": len(ZIP_BYTES)})
    path = q.get("path", "/")
    if path not in DIRS and path not in FILES:
        return httpx.Response(404, json={"description": "Resource not found."})
    if urlparse(url).path.endswith("/download"):
        return httpx.Response(200, json={"href": f"{DL_HOST}/get?p={path}"})
    res = _resource(path)
    if res["type"] == "dir":
        STATE["page_requests"] += 1
        children = DIRS[path]
        offset, limit = int(q.get("offset", 0)), int(q.get("limit", 20))
        # Sahifalashni tekshirish uchun har sahifada ko'pi bilan 2 ta element.
        page = children[offset:offset + min(limit, 2)]
        res["_embedded"] = {"items": [_resource(c) for c in page], "total": len(children),
                            "offset": offset, "limit": limit}
    return httpx.Response(200, json=res)


def mock_client(**kw):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True)


@pytest.fixture(autouse=True)
def _mock(monkeypatch):
    monkeypatch.setattr(yandex_disk, "_client", mock_client)
    monkeypatch.setattr(yandex_disk.asyncio, "sleep", _no_sleep)


async def _no_sleep(*_):
    return None


@pytest.fixture(scope="module")
def client():
    with TestClient(app_module.app) as c:
        assert c.post("/api/auth/login", json={"username": "admin", "password": "test-password-123"}).status_code == 200
        yield c


def test_normalize_link():
    assert yandex_disk.normalize_link("disk.yandex.ru/d/x") == "https://disk.yandex.ru/d/x"
    assert yandex_disk.normalize_link("https://yadi.sk/d/x") == "https://yadi.sk/d/x"
    assert yandex_disk.normalize_link("https://disk.360.yandex.ru/d/x")
    for bad in ("https://example.com/d/x", "https://disk.yandex.ru.evil.com/x", "ftp://disk.yandex.ru/x", ""):
        with pytest.raises(HTTPException):
            yandex_disk.normalize_link(bad)


def test_list_dir_paginates_and_sorts_folders_first():
    async def run():
        async with mock_client() as c:
            return await yandex_disk.list_dir(c, LINK, "/1-modul")
    listing = asyncio.run(run())
    assert [i["name"] for i in listing["items"]] == ["ichki", "1-dars.mp4", "izoh.txt"]
    assert [i["kind"] for i in listing["items"]] == ["dir", "video", "file"]


def test_single_file_link():
    async def run():
        async with mock_client() as c:
            return await yandex_disk.list_dir(c, LINK + "/single")
    listing = asyncio.run(run())
    assert listing["type"] == "file"
    assert listing["items"] == [{"name": "arxiv.zip", "path": "", "type": "file", "size": len(ZIP_BYTES),
                                 "modified": None, "kind": "zip"}]


def test_links_and_browse_endpoints(client):
    assert client.post("/api/yandex/links", data={"url": "https://example.com/x"}).status_code == 400
    assert client.post("/api/yandex/links", data={"url": "https://disk.yandex.ru/d/missing"}).status_code == 404
    r = client.post("/api/yandex/links", data={"url": LINK, "name": "Kurslar"})
    assert r.status_code == 200, r.text
    link = r.json()
    assert link["name"] == "Kurslar"
    # Ikkinchi marta qo'shilsa - takrorlanmaydi.
    assert client.post("/api/yandex/links", data={"url": LINK}).json()["id"] == link["id"]
    assert [l["id"] for l in client.get("/api/yandex/links").json()] == [link["id"]]
    # Faqat bitta havola saqlanadi: boshqasini qo'shish uchun avval eskisini o'chirish kerak.
    other = client.post("/api/yandex/links", data={"url": LINK + "/single"})
    assert other.status_code == 409 and "o'chiring" in other.json()["detail"]

    root = client.get("/api/yandex/list", params={"link_id": link["id"]}).json()
    assert [i["name"] for i in root["items"]] == ["1-modul", "arxiv.zip"]
    sub = client.get("/api/yandex/list", params={"link_id": link["id"], "path": "/1-modul/ichki"}).json()
    assert [i["path"] for i in sub["items"]] == ["/1-modul/ichki/qoshimcha.srt"]

    direct = client.get("/api/yandex/direct", params={"link_id": link["id"], "path": "/1-modul/izoh.txt"},
                        follow_redirects=False)
    assert direct.status_code == 302 and direct.headers["location"].startswith(DL_HOST)

    renamed = client.post(f"/api/yandex/links/{link['id']}/rename", data={"name": "Yangi"}).json()
    assert renamed["name"] == "Yangi"
    assert client.get("/api/yandex/list", params={"link_id": "yoq"}).status_code == 404


def test_download_folder_into_cloud(client, monkeypatch):
    # Fon ishchisini o'chirib, yuklashni testning o'zida bajaramiz.
    monkeypatch.setattr(yandex_disk, "_enqueue", lambda _id: None)
    link = client.post("/api/yandex/links", data={"url": LINK}).json()
    r = client.post("/api/yandex/download", json={"link_id": link["id"], "items": [
        {"path": "/1-modul", "type": "dir", "name": "1-modul"},
        {"path": "/arxiv.zip", "type": "file", "name": "arxiv.zip", "size": len(ZIP_BYTES)},
        {"path": "/1-modul/izoh.txt", "type": "file", "name": "izoh.txt", "size": 4},  # papka ichida ham bor
    ]})
    assert r.status_code == 200, r.text
    assert r.json()["count"] == 4
    # Navbatdagi fayllarni qayta tanlash - takrorlanmaydi.
    again = client.post("/api/yandex/download", json={"link_id": link["id"], "items": [
        {"path": "/arxiv.zip", "type": "file", "name": "arxiv.zip"}]})
    assert again.status_code == 400

    rows = client.get("/api/yandex/downloads").json()
    assert {x["status"] for x in rows} == {"queued"}
    STATE["fail_once"].add("/1-modul/1-dars.mp4")  # birinchi urinishda uzilib qoladi -> Range bilan davom

    async def run_all():
        for x in rows:
            await yandex_disk.run_download(x["id"])
        await asyncio.gather(*list(yandex_disk._post_tasks))  # thumbnail/zip tahlili
    asyncio.run(run_all())

    rows = {x["path"]: x for x in client.get("/api/yandex/downloads").json()}
    assert {x["status"] for x in rows.values()} == {"done"}, rows
    assert "bytes=1000-" in STATE["range_requests"]

    cloud = {f["id"]: f for f in client.get("/api/cloud-files").json()}
    video = cloud[rows["/1-modul/1-dars.mp4"]["cloud_file_id"]]
    assert video["kind"] == "video" and video["original_name"] == "1-modul - 1-dars.mp4"
    assert video["file_size"] == 3000
    z = cloud[rows["/arxiv.zip"]["cloud_file_id"]]
    assert z["kind"] == "zip" and z["zip_entry_count"] == 1
    srt = cloud[rows["/1-modul/ichki/qoshimcha.srt"]["cloud_file_id"]]
    assert srt["kind"] == "file" and srt["original_name"] == "ichki - qoshimcha.srt"
    f = db.fetchone("SELECT path FROM cloud_files WHERE id = ?", (video["id"],))
    assert open(f["path"], "rb").read() == FILES["/1-modul/1-dars.mp4"]

    # Tugaganlarni tozalash - Bulutdagi fayllar qoladi.
    assert client.delete("/api/yandex/downloads").status_code == 200
    assert client.get("/api/yandex/downloads").json() == []
    assert video["id"] in {f["id"] for f in client.get("/api/cloud-files").json()}


def _queued_row(path, size):
    admin = db.fetchone("SELECT id FROM users WHERE role = 'superadmin'")
    did = db.new_id()
    db.execute("INSERT INTO yandex_downloads (id, owner_id, link_name, public_key, path, name, size, downloaded, "
               "status, created_at, updated_at) VALUES (?, ?, 'x', ?, ?, ?, ?, 0, 'queued', ?, ?)",
               (did, admin["id"], LINK, path, path.rsplit("/", 1)[-1], size, db.now(), db.now()))
    return did


def test_video_done_before_slow_thumbnail(client, monkeypatch):
    """Video baytlari kelgach holat darhol 'done' - sekin ffmpeg (thumbnail) kutilmaydi."""
    import threading
    release = threading.Event()
    started = threading.Event()

    def slow_thumb(cloud_id, dest_dir, video_path):
        started.set()
        release.wait(5)
    monkeypatch.setattr(app_module, "_generate_cloud_thumbnail", slow_thumb)
    did = _queued_row("/1-modul/1-dars.mp4", len(FILES["/1-modul/1-dars.mp4"]))

    async def go():
        await yandex_disk.run_download(did)
        row = db.fetchone("SELECT * FROM yandex_downloads WHERE id = ?", (did,))
        assert row["status"] == "done" and row["cloud_file_id"]
        assert row["downloaded"] == row["size"]
        await asyncio.to_thread(started.wait, 5)
        assert started.is_set()
        release.set()
        await asyncio.gather(*list(yandex_disk._post_tasks))
    asyncio.run(go())


def test_extra_bytes_are_cut_at_known_size(client, monkeypatch):
    """Server e'lon qilingan hajmdan ortiq bayt yuborsa ham - fayl aynan size'da tugaydi."""
    did = _queued_row("/1-modul/izoh.txt", 2)  # haqiqiy fayl 4 bayt
    asyncio.run(yandex_disk.run_download(did))
    row = db.fetchone("SELECT * FROM yandex_downloads WHERE id = ?", (did,))
    assert row["status"] == "done"
    f = db.fetchone("SELECT path, file_size FROM cloud_files WHERE id = ?", (row["cloud_file_id"],))
    assert f["file_size"] == 2


def test_finish_failure_marks_error(client, monkeypatch):
    """Bulutga ko'chirishda xato bo'lsa qator 'downloading'da qotib qolmaydi."""
    def boom(r, part):
        raise OSError("disk to'la")
    monkeypatch.setattr(yandex_disk, "_finish", boom)
    did = _queued_row("/1-modul/izoh.txt", 4)
    asyncio.run(yandex_disk.run_download(did))
    row = db.fetchone("SELECT * FROM yandex_downloads WHERE id = ?", (did,))
    assert row["status"] == "error" and "disk to'la" in row["error"]


def test_missing_file_marks_error_and_retry(client, monkeypatch):
    monkeypatch.setattr(yandex_disk, "_enqueue", lambda _id: None)
    admin = db.fetchone("SELECT id FROM users WHERE role = 'superadmin'")
    did = db.new_id()
    db.execute("INSERT INTO yandex_downloads (id, owner_id, link_name, public_key, path, name, size, downloaded, "
               "status, created_at, updated_at) VALUES (?, ?, 'x', ?, '/yoq.mp4', 'yoq.mp4', 10, 0, 'queued', ?, ?)",
               (did, admin["id"], LINK, db.now(), db.now()))
    asyncio.run(yandex_disk.run_download(did))
    row = db.fetchone("SELECT * FROM yandex_downloads WHERE id = ?", (did,))
    assert row["status"] == "error" and "topilmadi" in row["error"]
    assert client.post(f"/api/yandex/downloads/{did}/retry").status_code == 200
    assert db.fetchone("SELECT status FROM yandex_downloads WHERE id = ?", (did,))["status"] == "queued"
    assert client.delete(f"/api/yandex/downloads/{did}").status_code == 200
    assert db.fetchone("SELECT status FROM yandex_downloads WHERE id = ?", (did,))["status"] == "cancelled"


def test_regular_user_cannot_use_yandex(client):
    user = db.fetchone("SELECT id FROM users WHERE username = 'yandex_user'")
    if not user:
        uid = db.new_id()
        db.execute("INSERT INTO users (id, username, password_hash, role, quota_bytes, active, created_at, "
                   "updated_at) VALUES (?, 'yandex_user', ?, 'user', 1000, 1, ?, ?)",
                   (uid, auth.hash_password("parol-12345"), db.now(), db.now()))
    with TestClient(app_module.app) as c:
        assert c.post("/api/auth/login", json={"username": "yandex_user", "password": "parol-12345"}).status_code == 200
        assert c.get("/api/yandex/links").status_code == 403


def test_folder_size_counts_everything_inside(client):
    link = client.get("/api/yandex/links").json()[0]
    yandex_disk.forget_sizes(LINK)
    r = client.get("/api/yandex/size", params={"link_id": link["id"], "path": "/1-modul"}).json()
    sub = FILES["/1-modul/1-dars.mp4"], FILES["/1-modul/izoh.txt"], FILES["/1-modul/ichki/qoshimcha.srt"]
    assert (r["size"], r["files"], r["folders"], r["partial"]) == (sum(len(x) for x in sub), 3, 1, False)
    root = client.get("/api/yandex/size", params={"link_id": link["id"]}).json()
    assert root["size"] == sum(len(v) for v in FILES.values()) and root["files"] == 4


def test_sizes_are_saved_and_not_recounted(client):
    link = client.get("/api/yandex/links").json()[0]
    client.get("/api/yandex/size", params={"link_id": link["id"]})
    # Bazada saqlangan: qayta so'ralsa ham, ro'yxat ochilsa ham Yandex'dagi papkalar qayta sanalmaydi.
    used = STATE["page_requests"]
    client.get("/api/yandex/size", params={"link_id": link["id"], "path": "/1-modul/ichki"})
    assert STATE["page_requests"] == used
    root = client.get("/api/yandex/list", params={"link_id": link["id"]}).json()
    assert STATE["page_requests"] == used + 1  # faqat ro'yxatning o'zi
    modul = next(i for i in root["items"] if i["name"] == "1-modul")
    assert modul["dir_size"]["files"] == 3 and modul["dir_size"]["computed_at"]
    assert db.fetchone("SELECT COUNT(*) n FROM yandex_sizes WHERE public_key = ?", (LINK,))["n"] == 3

    # "Qayta hisoblash": diskka yangi fayl qo'shildi - refresh bilan yangi hajm.
    FILES["/1-modul/ichki/yangi.mp4"] = b"N" * 500
    DIRS["/1-modul/ichki"].append("/1-modul/ichki/yangi.mp4")
    try:
        stale = client.get("/api/yandex/size", params={"link_id": link["id"], "path": "/1-modul"}).json()
        assert stale["files"] == 3
        fresh = client.get("/api/yandex/size", params={"link_id": link["id"], "path": "/1-modul",
                                                       "refresh": 1}).json()
        assert fresh["files"] == 4
        # Ota-papka (ildiz) ham eskirgan deb o'chirildi va yangidan hisoblanadi.
        root = client.get("/api/yandex/size", params={"link_id": link["id"]}).json()
        assert root["files"] == 5
    finally:
        del FILES["/1-modul/ichki/yangi.mp4"]
        DIRS["/1-modul/ichki"].remove("/1-modul/ichki/yangi.mp4")
        yandex_disk.forget_sizes(LINK)


def test_delete_then_add_new_link(client):
    link = client.get("/api/yandex/links").json()[0]
    client.get("/api/yandex/size", params={"link_id": link["id"]})
    assert client.delete(f"/api/yandex/links/{link['id']}").status_code == 200
    assert client.get("/api/yandex/links").json() == []
    # Havola o'chirilganda uning saqlangan hajmlari ham o'chadi.
    assert db.fetchone("SELECT COUNT(*) n FROM yandex_sizes WHERE public_key = ?", (LINK,))["n"] == 0
    new = client.post("/api/yandex/links", data={"url": LINK + "/single"})
    assert new.status_code == 200
    assert [l["url"] for l in client.get("/api/yandex/links").json()] == [LINK + "/single"]


def test_long_cyrillic_name_fits_on_disk(client, monkeypatch):
    """Papka va fayl nomi uzun (kirillcha) bo'lsa ham - "File name too long" bo'lmaydi."""
    folder = "Модуль 2. Методы рентгенологической оценки. Анализ зоны имплантации"
    path = f"/{folder}/{folder} часть 3 " + "очень длинное название " * 6 + ".mp4"
    monkeypatch.setitem(FILES, path, b"v" * 50)
    did = _queued_row(path, 50)
    monkeypatch.setattr(app_module, "_generate_cloud_thumbnail", lambda *a: None)
    asyncio.run(yandex_disk.run_download(did))
    row = db.fetchone("SELECT * FROM yandex_downloads WHERE id = ?", (did,))
    assert row["status"] == "done", row["error"]
    f = db.fetchone("SELECT * FROM cloud_files WHERE id = ?", (row["cloud_file_id"],))
    assert len(f["filename"].encode("utf-8")) <= 200 and f["filename"].endswith(".mp4")
    assert f["filename"].startswith(folder + " часть 3")  # papka nomi takrorlanmadi
    assert open(f["path"], "rb").read() == b"v" * 50
