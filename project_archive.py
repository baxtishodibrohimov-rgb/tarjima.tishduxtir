"""Kutubxona loyihasining "tiklash arxivi".

Video Bazaga yuborilgan loyiha Kutubxonadan (serverdan) o'chirilishidan OLDIN uning bazadagi barcha
yozuvlari (video, matn bo'laklari, tarjima, SRT natijalari, TTS ishlari va har bir segment matni/audiosi,
ikkinchi provayder treklari, ruscha o'rganish treki, jurnal) va disk fayllari Telegram'ga arxiv bo'lib
yuboriladi. Keyin istalgan paytda shu arxivdan loyiha Kutubxonaga avvalgi holatida - o'sha papkada,
o'sha id bilan - qaytariladi.

Arxiv tarkibi:
  * manifest.json - yozuvlar (snapshot) va har bir faylning qayerda turgani;
  * kichik fayllar (SRT/TXT, TTS segment audiolari, ...) - zip ichida;
  * Video Bazaga allaqachon yuborilgan fayllar (videolar, audio) - qayta yuborilmaydi, Telegram file_id;
  * yuborilmagan katta fayllar (masalan asl video) - alohida hujjat bo'lib yuboriladi.
Bo'laklar (chunks) audio fayllari arxivlanmaydi - ular asl videodan bepul qayta olinadi.
"""
import json
import shutil
import zipfile
from pathlib import Path

import database as db
from storage import CHUNKS_DIR, CLOUD_DIR, DB_DIR, RESULTS_DIR, SPLIT_DIR, STORAGE_DIR, TTS_DIR, UPLOADS_DIR, VIDEOS_DIR

VERSION = 1
ARCHIVE_LABEL = "🗄 Tiklash arxivi"
INLINE_MAX = 50 * 1024 * 1024          # bundan kichik fayllar zip ichiga
ZIP_MAX = 1800 * 1024 * 1024           # bitta zip (Telegram hujjati) chegarasi
SKIP_DIRS = (CHUNKS_DIR, SPLIT_DIR, UPLOADS_DIR, DB_DIR, CLOUD_DIR)
VIDEO_TABLES = ("chunks", "results", "audio_tracks", "learning_tracks", "freeze_point_events", "job_logs")


def _rel(path) -> str | None:
    """STORAGE_DIR ichidagi mavjud fayl bo'lsa - nisbiy yo'li, aks holda None."""
    if not isinstance(path, str) or not path or len(path) > 1000 or "\n" in path:
        return None
    try:
        p = Path(path).resolve()
        if not p.is_file():
            return None
        rel = p.relative_to(STORAGE_DIR)
    except (OSError, ValueError):
        return None
    if any(p.is_relative_to(d) for d in SKIP_DIRS):
        return None
    return rel.as_posix()


def snapshot(video_id: str) -> dict:
    """Loyihaning bazadagi barcha yozuvlari va kerakli fayllar ro'yxati."""
    v = db.fetchone("SELECT * FROM videos WHERE id = ?", (video_id,))
    if not v:
        raise ValueError("Video topilmadi.")
    tables = {"videos": [v]}
    for t in VIDEO_TABLES:
        order = "id" if t == "job_logs" else "rowid"
        tables[t] = db.fetchall(f"SELECT * FROM {t} WHERE video_id = ? ORDER BY {order}", (video_id,))
    job_ids = [v.get("tts_job_id")] + [r["id"] for r in db.fetchall("SELECT id FROM tts_jobs WHERE video_id = ?", (video_id,))]
    job_ids += [r.get("tts_job_id") for r in tables["audio_tracks"] + tables["learning_tracks"]]
    job_ids = [j for j in dict.fromkeys(job_ids) if j]
    marks = ",".join("?" * len(job_ids))
    tables["tts_jobs"] = db.fetchall(f"SELECT * FROM tts_jobs WHERE id IN ({marks})", job_ids) if job_ids else []
    tables["tts_segments"] = (db.fetchall(f"SELECT * FROM tts_segments WHERE job_id IN ({marks}) ORDER BY job_id, seg_index",
                                          job_ids) if job_ids else [])
    # Kutubxona papkasi - nomlar zanjiri (papka o'chirilgan bo'lsa qayta ochiladi)
    folders, cur = [], v.get("folder_id")
    for _ in range(20):
        if not cur:
            break
        f = db.fetchone("SELECT id, name, parent_id FROM folders WHERE id = ?", (cur,))
        if not f:
            break
        folders.insert(0, f["name"])
        cur = f["parent_id"]

    files = []
    for rows in tables.values():
        for row in rows:
            for val in row.values():
                rel = _rel(val)
                if rel:
                    files.append(rel)
    for d in [VIDEOS_DIR / video_id, RESULTS_DIR / video_id] + [TTS_DIR / j for j in job_ids]:
        if d.is_dir():
            for p in sorted(d.rglob("*")):
                rel = _rel(str(p))
                if rel:
                    files.append(rel)
    files = list(dict.fromkeys(files))
    return {"version": VERSION, "storage_dir": str(STORAGE_DIR), "video_id": video_id, "title": v.get("original_name"),
            "library_folders": folders, "tables": tables,
            "sizes": {f: (STORAGE_DIR / f).stat().st_size for f in files}}


def plan(snap: dict, uploaded: dict) -> tuple:
    """uploaded: {mutlaq yo'l: [file_id, ...]} - Video Bazaga shu yuklashda yuborilgan fayllar.
    Qaytaradi: (zips [[rel,...],...], big [rel,...], locations {rel: {...}})."""
    uploaded = {str(Path(k).resolve()): v for k, v in uploaded.items()}
    zips, big, loc, cur, cur_size = [], [], {}, [], 0
    for rel, size in snap["sizes"].items():
        ids = uploaded.get(str((STORAGE_DIR / rel).resolve()))
        if ids:
            loc[rel] = {"tg": list(ids)}
        elif size > INLINE_MAX:
            big.append(rel)
        else:
            if cur and cur_size + size > ZIP_MAX:
                zips.append(cur)
                cur, cur_size = [], 0
            cur.append(rel)
            cur_size += size
    if cur or not zips:
        zips.append(cur)
    for n, group in enumerate(zips, start=1):
        for rel in group:
            loc[rel] = {"zip": n}
    return zips, big, loc


def write_zips(snap: dict, zips: list, loc: dict, out_dir: Path) -> list:
    """manifest.json birinchi zip'ga yoziladi. Qaytaradi: zip fayllar ro'yxati."""
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = dict(snap, files=loc, zip_count=len(zips))
    paths = []
    for n, group in enumerate(zips, start=1):
        path = out_dir / f"arxiv_{n}.zip"
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as z:
            if n == 1:
                z.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False, default=str))
            for rel in group:
                z.write(STORAGE_DIR / rel, "files/" + rel)
        paths.append(path)
    return paths


# ------------------------------------------------------------------ tiklash

def read_manifest(zip_path: Path) -> dict:
    with zipfile.ZipFile(zip_path) as z:
        m = json.loads(z.read("manifest.json"))
    if m.get("version") != VERSION:
        raise ValueError("Arxiv versiyasi tanish emas.")
    return m


def _fix_path(val, old_root: str):
    if isinstance(val, str) and old_root and old_root != str(STORAGE_DIR) and val.startswith(old_root):
        return str(STORAGE_DIR) + val[len(old_root):]
    return val


def library_folder(owner_id: str, names: list):
    """Papkalar zanjirini nomi bo'yicha topadi, yo'qlarini yaratadi."""
    parent = None
    for name in names:
        f = db.fetchone("SELECT id FROM folders WHERE owner_id = ? AND parent_id IS ? AND name = ? COLLATE NOCASE",
                        (owner_id, parent, name))
        if f:
            parent = f["id"]
            continue
        last = db.fetchone("SELECT COALESCE(MAX(sort_order), -1) AS n FROM folders WHERE owner_id = ? AND parent_id IS ?",
                           (owner_id, parent))
        fid = db.new_id()
        db.execute("INSERT INTO folders (id, name, parent_id, sort_order, created_at, owner_id) VALUES (?, ?, ?, ?, ?, ?)",
                   (fid, name, parent, int(last["n"]) + 1, db.now(), owner_id))
        parent = fid
    return parent


def _columns(table: str) -> set:
    return {r["name"] for r in db.fetchall(f"PRAGMA table_info({table})")}


def insert_rows(m: dict, owner_id: str, item_id: str):
    """Yozuvlarni bazaga qaytaradi (yo'llar kerak bo'lsa yangi STORAGE_DIR'ga moslanadi)."""
    old_root = m.get("storage_dir") or ""
    v = m["tables"]["videos"][0]
    snap_owner = v.get("owner_id")
    if not snap_owner or not db.fetchone("SELECT 1 FROM users WHERE id = ?", (snap_owner,)):
        snap_owner = owner_id
    folder_id = library_folder(snap_owner, m.get("library_folders") or [])
    order = ["videos", "tts_jobs", "tts_segments", "chunks", "results", "audio_tracks", "learning_tracks",
             "freeze_point_events", "job_logs"]
    for table in order:
        cols = _columns(table)
        for row in m["tables"].get(table) or []:
            row = {k: _fix_path(val, old_root) for k, val in row.items() if k in cols}
            if table == "job_logs":
                row.pop("id", None)
            if table == "videos":
                row.update(owner_id=snap_owner, folder_id=folder_id, bot_upload_status="done",
                           bot_upload_error=None, bot_item_id=item_id, last_opened_at=db.now())
                row = {k: val for k, val in row.items() if k in cols}
            keys = list(row)
            db.execute(f"INSERT OR IGNORE INTO {table} ({', '.join(keys)}) VALUES ({', '.join('?' * len(keys))})",
                       [row[k] for k in keys])
    return folder_id


def extract_zip(zip_path: Path, written: list):
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            if not info.filename.startswith("files/") or info.is_dir():
                continue
            target = (STORAGE_DIR / info.filename[len("files/"):]).resolve()
            if not target.is_relative_to(STORAGE_DIR):
                continue  # xavfli yo'l
            target.parent.mkdir(parents=True, exist_ok=True)
            with z.open(info) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst, 4 * 1024 * 1024)
            written.append(target)


def join_parts(parts: list, target: Path):
    """1.9 GB'lik qismlarga bo'lingan videoni qayta bitta faylga yig'adi (qayta kodlamasdan)."""
    import subprocess
    import transcription
    target.parent.mkdir(parents=True, exist_ok=True)
    if len(parts) == 1:
        shutil.move(str(parts[0]), target)
        return
    lst = target.parent / (target.name + ".parts.txt")
    lst.write_text("".join(f"file '{Path(p).resolve().as_posix()}'\n" for p in parts))
    try:
        r = subprocess.run([transcription.ffmpeg_exe(), "-y", "-loglevel", "error", "-f", "concat", "-safe", "0",
                            "-i", str(lst), "-c", "copy", str(target)], capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(f"Video qismlarini birlashtirib bo'lmadi: {r.stderr[-300:]}")
    finally:
        lst.unlink(missing_ok=True)
        for p in parts:
            Path(p).unlink(missing_ok=True)


def restore_size(m: dict) -> int:
    return sum(int(s) for s in (m.get("sizes") or {}).values())


def disk_free() -> int:
    return shutil.disk_usage(STORAGE_DIR).free


def target_path(rel: str) -> Path:
    target = (STORAGE_DIR / rel).resolve()
    if not target.is_relative_to(STORAGE_DIR):
        raise ValueError(f"Arxivda noto'g'ri yo'l: {rel}")
    return target


def remove_written(paths: list):
    for p in paths:
        try:
            Path(p).unlink(missing_ok=True)
        except OSError:
            pass

