"""Agent (Claude) ulanishi: agent kalitlari, /mcp (JSON-RPC) asboblari va Dasturni yangilash."""
import json

import pytest
from fastapi.testclient import TestClient

import app as app_module
import agent_mcp
import database as db
import updater


@pytest.fixture(scope="module")
def client():
    with TestClient(app_module.app) as c:
        r = c.post("/api/auth/login", json={"username": "admin", "password": "test-password-123"})
        assert r.status_code == 200
        yield c


@pytest.fixture(scope="module")
def token(client):
    r = client.post("/api/agent/tokens", json={"label": "Test Claude"})
    assert r.status_code == 200, r.text
    assert r.json()["token"].startswith("dsa_")
    return r.json()["token"]


@pytest.fixture()
def agent(token):
    """Cookie'siz, faqat agent kaliti bilan ishlaydigan mijoz."""
    c = TestClient(app_module.app)
    c.headers["Authorization"] = f"Bearer {token}"
    return c


def rpc(c, method, params=None, mid=1, path="/mcp"):
    r = c.post(path, json={"jsonrpc": "2.0", "id": mid, "method": method, "params": params or {}})
    assert r.status_code == 200, r.text
    return r.json()


def call(c, name, **args):
    res = rpc(c, "tools/call", {"name": name, "arguments": args})["result"]
    return res["isError"], res["content"][0]["text"]


def _video(status="transcription_ready", **cols):
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    vid = db.new_id()
    db.execute("INSERT INTO videos (id, original_name, status, owner_id, duration, created_at, updated_at) "
               "VALUES (?, ?, ?, ?, ?, ?, ?)", (vid, "Implant 3-dars.mp4", status, owner, 3600, db.now(), db.now()))
    for k, v in cols.items():
        db.execute(f"UPDATE videos SET {k} = ? WHERE id = ?", (v, vid))
    return vid


def test_token_is_listed_masked_and_never_returned_again(client, token):
    rows = client.get("/api/agent/tokens").json()
    row = next(r for r in rows if r["label"] == "Test Claude")
    assert token not in json.dumps(rows)
    assert row["masked"].startswith("dsa_…")
    stored = db.fetchone("SELECT token_hash FROM agent_tokens WHERE id = ?", (row["id"],))["token_hash"]
    assert token not in stored and len(stored) == 64


def test_mcp_requires_valid_token():
    c = TestClient(app_module.app)
    assert c.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}).status_code == 401
    c.headers["Authorization"] = "Bearer dsa_notreal"
    assert c.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}).status_code == 401


def test_bearer_token_opens_regular_api(agent):
    r = agent.get("/api/videos")
    assert r.status_code == 200


def test_query_token_only_for_mcp(token):
    c = TestClient(app_module.app)
    assert rpc(c, "ping", path=f"/mcp?token={token}")["result"] == {}
    assert c.get(f"/api/videos?token={token}").status_code == 401


def test_agent_cannot_manage_its_own_tokens(agent):
    assert agent.get("/api/agent/tokens").status_code == 403
    assert agent.post("/api/agent/tokens", json={}).status_code == 403


def test_initialize_and_tools_list(agent):
    init = rpc(agent, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                     "clientInfo": {"name": "test", "version": "1"}})["result"]
    assert init["protocolVersion"] == "2025-06-18"
    assert init["serverInfo"]["name"] == "darslik-studiyasi"
    assert "tools" in init["capabilities"]
    # Bildirishnoma - javobsiz 202
    assert agent.post("/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"}).status_code == 202
    tools = rpc(agent, "tools/list")["result"]["tools"]
    names = {t["name"] for t in tools}
    for n in ("holat", "videolar", "video", "kutish", "matn_olish", "original_matn", "matnni_tasdiqlash",
              "tarjima_qilish", "tarjimani_tuzatish", "audio_narxi", "audio_yaratish", "video_yigish", "botga_yuborish"):
        assert n in names
    for t in tools:
        assert t["inputSchema"]["type"] == "object"


def test_unknown_method_and_tool(agent):
    assert rpc(agent, "nope/nope")["error"]["code"] == -32601
    assert rpc(agent, "tools/call", {"name": "yoq", "arguments": {}})["error"]["code"] == -32602


def test_holat_and_videolar(agent):
    vid = _video()
    err, text = call(agent, "holat")
    assert not err, text
    data = json.loads(text)
    assert data["foydalanuvchi"]["username"] == "admin"
    err, text = call(agent, "videolar", qidiruv="implant")
    assert not err
    found = [v for v in json.loads(text)["videolar"] if v["id"] == vid]
    assert found and "matnni_tasdiqlash" in found[0]["keyingi_qadam"]


def test_video_shows_cost_estimate_before_transcribing(agent):
    vid = _video(status="uploaded")
    err, text = call(agent, "video", video_id=vid)
    assert not err
    data = json.loads(text)
    assert data["taxminiy_narx_usd"]["matn_olish_elevenlabs"] > 0
    assert "matn_olish" in data["keyingi_qadam"]


def test_transcript_edit_and_approve_flow(agent):
    segs = [{"start": 0, "end": 2, "text": "Привет"}, {"start": 2, "end": 4, "text": "мир"}]
    vid = _video(transcript_segments=json.dumps(segs), transcript_text="Привет мир")
    err, text = call(agent, "original_matn", video_id=vid)
    assert not err and json.loads(text)["jami"] == 2
    err, text = call(agent, "original_matnni_tuzatish", video_id=vid, tuzatishlar=[{"index": 1, "matn": "мир!"}])
    assert not err, text
    blocks = agent.get(f"/api/videos/{vid}/transcript/blocks").json()
    assert [b["text"] for b in blocks] == ["Привет", "мир!"]
    err, text = call(agent, "original_matnni_tuzatish", video_id=vid, tuzatishlar=[{"index": 9, "matn": "x"}])
    assert err and "Blok 9" in text
    err, text = call(agent, "matnni_tasdiqlash", video_id=vid)
    assert not err, text
    assert db.fetchone("SELECT status FROM videos WHERE id = ?", (vid,))["status"] == "transcription_approved"
    # Ikkinchi marta - endpoint xatosi agentga tushunarli matn bo'lib qaytadi.
    err, text = call(agent, "matnni_tasdiqlash", video_id=vid)
    assert err and "HTTP 4" in text


def test_bot_send_requires_explicit_confirmation(agent):
    vid = _video(status="completed")
    err, text = call(agent, "botga_yuborish", video_id=vid, tasdiqlandi=False)
    assert err and "tasdiq" in text


def test_other_users_video_is_hidden(agent):
    other = db.new_id()
    db.execute("INSERT INTO users (id, username, password_hash, role, active, quota_bytes, created_at) "
               "VALUES (?, ?, 'x', 'user', 1, 0, ?)", (other, "begona", db.now()))
    owner = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    db.execute("INSERT INTO agent_tokens (id, user_id, token_hash, label, created_at) VALUES (?, ?, ?, ?, ?)",
               (db.new_id(), other, __import__("hashlib").sha256(b"dsa_begona").hexdigest(), "b", db.now()))
    vid = _video()
    assert db.fetchone("SELECT owner_id FROM videos WHERE id = ?", (vid,))["owner_id"] == owner
    c = TestClient(app_module.app)
    c.headers["Authorization"] = "Bearer dsa_begona"
    err, text = call(c, "video", video_id=vid)
    assert err and "404" in text


def test_aisha_key_saved_encrypted_and_used_as_default(client, agent):
    me = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    assert agent_mcp._provider(agent_mcp.Ctx("", {"id": me}, ""), {}) == "openai"
    assert client.post("/api/agent/aisha-key", json={"key": "aisha-secret-12345"}).json()["saved"]
    raw = db.get_user_setting(me, agent_mcp.AISHA_SETTING)
    assert "aisha-secret" not in raw
    assert agent_mcp._aisha_key_for(me) == "aisha-secret-12345"
    assert agent_mcp._provider(agent_mcp.Ctx("", {"id": me}, ""), {}) == "aisha"
    assert client.get("/api/agent/aisha-key").json()["saved"]
    client.post("/api/agent/aisha-key", json={"key": ""})
    assert agent_mcp._aisha_key_for(me) == ""


def test_deleted_token_stops_working(client):
    r = client.post("/api/agent/tokens", json={"label": "vaqtinchalik"}).json()
    c = TestClient(app_module.app)
    c.headers["Authorization"] = f"Bearer {r['token']}"
    assert rpc(c, "ping")["result"] == {}
    client.delete(f"/api/agent/tokens/{r['id']}")
    assert c.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}).status_code == 401


# ------------------------------------------------------------------ Dasturni yangilash

def test_update_status_not_installed(client):
    d = client.get("/api/admin/update").json()
    assert d["installed"] is False and d["auto"] is False  # avtomatik yangilash standart o'chiq


def test_update_request_and_auto_toggle(client):
    d = client.post("/api/admin/update").json()
    assert d["pending_request"]["mode"] == "update"
    req = json.loads((updater.UPDATE_DIR / "request.json").read_text())
    assert req["by"] == "admin"
    assert client.post("/api/admin/update/auto", json={"enabled": True}).json()["auto"] is True
    assert (updater.UPDATE_DIR / "auto.on").exists()
    assert client.post("/api/admin/update/auto", json={"enabled": False}).json()["auto"] is False
    assert not (updater.UPDATE_DIR / "auto.on").exists()


def test_update_status_reads_host_files(client):
    (updater.UPDATE_DIR / "status.json").write_text(json.dumps({
        "state": "up_to_date", "current": "abc1234", "remote": "abc1234",
        "checked_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat()}))
    (updater.UPDATE_DIR / "update.log").write_text("qator1\nqator2\n")
    (updater.UPDATE_DIR / "last_update").write_text("2026-12-25T10:00:00Z abc1234 Yangi narsa qo'shildi\n")
    (updater.UPDATE_DIR / "changes.txt").write_text("f60a637|2026-12-25 11:30|Agent ulanishi\nab12cd3|2026-12-25 11:00|Tuzatish\n")
    (updater.UPDATE_DIR / "changed_files.txt").write_text(" app.py | 10 +++\n")
    d = client.get("/api/admin/update").json()
    assert d["installed"] is True and d["status"]["state"] == "up_to_date"
    assert d["log"].endswith("qator2")
    assert d["last_update"]["subject"] == "Yangi narsa qo'shildi"
    assert [c["hash"] for c in d["changes"]] == ["f60a637", "ab12cd3"]
    assert d["changes"][0]["subject"] == "Agent ulanishi"
    assert "app.py" in d["changed_files"]


def test_agent_token_of_regular_user_cannot_update():
    c = TestClient(app_module.app)
    c.headers["Authorization"] = "Bearer dsa_begona"
    assert c.post("/api/admin/update").status_code == 403


# ------------------------------------------------------------------ xatolar va loglar

def test_empty_voice_falls_back_to_default():
    import tts
    me = db.fetchone("SELECT id FROM users WHERE username = 'admin'")["id"]
    assert tts.default_voice("openai", "", "", me) == ("alloy", "")
    assert tts.default_voice("openai", "nova", "", me) == ("nova", "")
    assert tts.default_voice("aisha", "", "", me) == ("Gulnoza", "Neutral")
    db.set_user_setting(me, "openai_default_voice", "coral")
    try:
        assert tts.default_voice("openai", " ", "", me)[0] == "coral"
    finally:
        db.set_user_setting(me, "openai_default_voice", "alloy")


def _failed_learning_job(vid, n=3):
    jid = db.new_id()
    db.execute("INSERT INTO tts_jobs (id, title, provider, voice, status, total_segments, completed_segments, error, "
               "created_at) VALUES (?, 't', 'openai', '', 'error', ?, 0, ?, ?)", (jid, n, f"{n} ta segmentda xato.", db.now()))
    for i in range(n):
        reason = ("OpenAI xatosi: Invalid value for 'voice'. api_key=sk-abcdefghijkl" if i < n - 1
                  else "OpenAI xatosi: HTTP 429 Too Many Requests")
        db.execute("INSERT INTO tts_segments (id, job_id, seg_index, start_sec, end_sec, status, error, error_stage, "
                   "error_type, error_category, attempts) VALUES (?, ?, ?, ?, ?, 'error', ?, 'api', 'RuntimeError', ?, 3)",
                   (db.new_id(), jid, i, i * 2.0, i * 2.0 + 1.5,
                    f"Segment {i + 1} (indeks {i}), 00:00:0{i}.000–00:00:0{i}.500; bosqich=api; sabab={reason}",
                    "rate_limit" if i == n - 1 else "provider_or_processing"))
    db.execute("INSERT INTO learning_tracks (video_id, tts_job_id, audio_status, error) VALUES (?, ?, 'error', ?)",
               (vid, jid, f"{n} ta segmentda xato."))
    return jid


def test_xatolar_groups_segment_errors_with_full_reason(agent):
    vid = _video(status="completed")
    _failed_learning_job(vid, n=3)
    err, text = call(agent, "xatolar", video_id=vid)
    assert not err, text
    d = json.loads(text)
    assert d["jami_xato_segmentlar"] == 3
    job = d["ish_xatolari"][0]
    assert job["ish"] == "learning audio" and job["xato_segmentlar"] == 3
    top = job["sabablar"][0]
    assert top["soni"] == 2 and "Invalid value for 'voice'" in top["sabab"]
    assert "sk-abcdefghijkl" not in text and "[YASHIRILDI]" in text
    assert any("429" in g["sabab"] and g["toifa"] == "rate_limit" for g in job["sabablar"])
    # video() ham qisqa xulosani ko'rsatadi
    err, text = call(agent, "video", video_id=vid)
    assert json.loads(text)["xatolar_qisqa"]["jami_xato_segmentlar"] == 3


def test_server_logs_capture_warnings_and_redact(agent):
    import logging
    logging.getLogger("darslik.test").error("OpenAI rad etdi: Authorization: Bearer sk-secretsecret123")
    err, text = call(agent, "server_loglari", qidiruv="rad etdi")
    assert not err, text
    d = json.loads(text)
    assert d["server_xatolari"] and "sk-secretsecret123" not in text


def test_server_logs_superadmin_only():
    c = TestClient(app_module.app)
    c.headers["Authorization"] = "Bearer dsa_begona"
    err, text = call(c, "server_loglari")
    assert err and "super-admin" in text


def test_papka_yaratish_and_place_video(agent):
    err, text = call(agent, "papka_yaratish", nomi="Implantologiya-test")
    assert not err, text
    top = json.loads(text)
    assert top["yaratildi"] and top["parent_id"] is None
    err, text = call(agent, "papka_yaratish", nomi="5-modul", ota_papka_id=top["id"])
    sub = json.loads(text)
    assert sub["yaratildi"] and sub["parent_id"] == top["id"]
    err, text = call(agent, "papka_yaratish", nomi="5-MODUL", ota_papka_id=top["id"])
    again = json.loads(text)
    assert not err and again["yaratildi"] is False and again["id"] == sub["id"]
    err, text = call(agent, "papka_yaratish", nomi="x", ota_papka_id="yoq-papka")
    assert err and "404" in text
    vid = _video()
    err, text = call(agent, "papkaga_qoyish", video_id=vid, papka_id=sub["id"])
    assert not err, text
    assert db.fetchone("SELECT folder_id FROM videos WHERE id = ?", (vid,))["folder_id"] == sub["id"]


def test_video_baza_album_requires_confirmation(agent):
    err, text = call(agent, "video_bazaga_albom", video_idlar=["a", "b"], tasdiqlandi=False)
    assert err and "tasdiq" in text
