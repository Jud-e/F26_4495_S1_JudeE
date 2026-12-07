"""
Persistence tests against a real Postgres.

    DATABASE_URL=postgresql://user@host/medguard python3 dashboard-api/test_persistence.py

Skips (exit 0) when DATABASE_URL is not set. Run from the repository root.

The database named in DATABASE_URL must end in "_test" (for example medguard_test). The test
creates it if it is missing and drops and recreates its tables, so it refuses to run against
anything else, which keeps your demo data safe.
"""
import os, sys
URL = os.environ.get("DATABASE_URL")
if not URL:
    print("DATABASE_URL not set: skipping persistence tests"); sys.exit(0)
os.environ["DISABLE_KAFKA"] = "1"
os.environ["DB_CONNECT_ATTEMPTS"] = "1"
sys.path.insert(0, "dashboard-api")
from fastapi.testclient import TestClient
import psycopg
import psycopg.sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
import auth, main

# ---- make sure the test database exists, and refuse to touch any other one ----
_info = conninfo_to_dict(URL)
_dbname = _info.get("dbname", "")
if not _dbname.endswith("_test"):
    sys.exit(f"Refusing to run: database '{_dbname}' does not end in _test. "
             "This test drops tables, so point DATABASE_URL at a throwaway database such as medguard_test.")
with psycopg.connect(make_conninfo(**{**_info, "dbname": "postgres"}), autocommit=True) as _admin:
    if not _admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (_dbname,)).fetchone():
        _admin.execute(psycopg.sql.SQL("CREATE DATABASE {}").format(psycopg.sql.Identifier(_dbname)))
        print(f"created database {_dbname}")

H = lambda t: {"Authorization": f"Bearer {t}"}
base = {"message_id": "m1", "device_id": "infusion-pump-001", "device_type": "infusion_pump", "patient_id": "P-1",
        "unit": "ICU-3", "timestamp": "2026-10-15T10:00:00Z", "ingested_at": "2026-10-15T10:00:01+00:00",
        "risk_score": 0, "vulnerability_flags": ["auto_lock_disabled"], "remediation_tips": ["tip"]}

def count(table):
    with psycopg.connect(URL) as c:
        return c.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

def forget_everything():
    """What a process restart does to memory."""
    main.devices.clear(); main.history.clear(); main.alerts.clear(); main._signatures.clear(); main._alert_seq = 0
    auth.audit.clear(); auth._audit_seq = 0; auth.sessions.clear()

with psycopg.connect(URL, autocommit=True) as c:
    c.execute("DROP TABLE IF EXISTS devices, alerts, audit_log, risk_history, summaries")

# ---- run 1: normal use writes through to Postgres ----
main.DATABASE_URL = URL
with TestClient(main.app) as c:
    assert c.get("/health").json()["persistence"] == "postgres"
    admin = c.post("/api/login", json={"username": "admin", "password": "admin123"}).json()["token"]
    c.portal.call(main.process, base)
    first_alert = main.alerts[0]
    assert c.post(f"/api/alerts/{first_alert['id']}/ack", headers=H(admin)).status_code == 200
    c.portal.call(main.process, dict(base, message_id="m2", vulnerability_flags=["auto_lock_disabled", "infusion_rate_mismatch"]))
    second_id = main.alerts[0]["id"]
    assert second_id == first_alert["id"] + 1
    assert count("devices") == 1 and count("alerts") == 2 and count("audit_log") >= 4
    with psycopg.connect(URL) as conn:
        assert conn.execute("SELECT ack_by FROM alerts WHERE id=%s", (first_alert["id"],)).fetchone()[0] == "admin"

# ---- run 2: after a "restart" everything comes back ----
forget_everything()
with TestClient(main.app) as c:
    admin = c.post("/api/login", json={"username": "admin", "password": "admin123"}).json()["token"]
    devs = c.get("/api/devices", headers=H(admin)).json()
    assert [d["device_id"] for d in devs] == ["infusion-pump-001"]
    alerts = c.get("/api/alerts", headers=H(admin)).json()
    assert [a["id"] for a in alerts] == [second_id, first_alert["id"]]            # newest first, order kept
    acked = next(a for a in alerts if a["id"] == first_alert["id"])
    assert acked["ack"]["by"] == "admin" and next(a for a in alerts if a["id"] == second_id)["ack"] is None
    audit = c.get("/api/audit", headers=H(admin)).json()
    actions = [e["action"] for e in audit]
    assert "alert_raised" in actions and "alert_ack" in actions and actions.count("login") == 2
    assert audit[0]["id"] > audit[-1]["id"]                                        # numbering continues, no restart at 1
    # the same problems arriving again do NOT raise a duplicate alert...
    c.portal.call(main.process, dict(base, message_id="m3", vulnerability_flags=["auto_lock_disabled", "infusion_rate_mismatch"]))
    assert len(main.alerts) == 2
    # ...but a change does, and the id continues from where it was
    c.portal.call(main.process, dict(base, message_id="m4", vulnerability_flags=["tls_disabled"]))
    assert main.alerts[0]["id"] == second_id + 1
    # nurses still only see their own devices after a restore
    nurse = c.post("/api/login", json={"username": "nurse.ben", "password": "nurse123"}).json()["token"]
    assert c.get("/api/devices", headers=H(nurse)).json() == []

# ---- the model's explanation survives a restart too ----
why = ["infusion_rate_ml_per_hr = 400 (normal 20 to 150)"]
with TestClient(main.app) as c:
    c.portal.call(main.process, dict(base, message_id="m6", device_id="infusion-pump-002", risk_score=95,
                                     vulnerability_flags=[], risk_reasons=why))
forget_everything()
with TestClient(main.app) as c:
    admin = c.post("/api/login", json={"username": "admin", "password": "admin123"}).json()["token"]
    restored = next(a for a in c.get("/api/alerts", headers=H(admin)).json() if a["device_id"] == "infusion-pump-002")
    assert restored["explanations"] == why and "high_risk_score" in restored["reasons"]

# ---- the remediation lifecycle survives a restart ----
with TestClient(main.app) as c:
    adm = c.post("/api/login", json={"username": "admin", "password": "admin123"}).json()["token"]
    c.portal.call(main.process, dict(base, message_id="rm1", device_id="infusion-pump-004", vulnerability_flags=["tls_disabled"]))
    aid = next(a["id"] for a in main.alerts if a["device_id"] == "infusion-pump-004")
    assert c.post(f"/api/alerts/{aid}/fix", json={"note": "Turned TLS back on"}, headers=H(adm)).status_code == 200
forget_everything()
with TestClient(main.app) as c:
    adm = c.post("/api/login", json={"username": "admin", "password": "admin123"}).json()["token"]
    got = next(a for a in c.get("/api/alerts", headers=H(adm)).json() if a["id"] == aid)
    assert got["remediation"]["status"] == "fixed" and got["remediation"]["fixed"]["note"] == "Turned TLS back on"

# ---- risk history survives a restart, keeps the highest score per slot, and old rows are pruned ----
import time as _time
_now = _time.time()
_iso = lambda ago: _time.strftime("%Y-%m-%dT%H:%M:%SZ", _time.gmtime(_now - ago))
with TestClient(main.app) as c:
    for i, (score, ago) in enumerate([(40, 600), (90, 300), (20, 299), (10, 60)]):
        c.portal.call(main.process, dict(base, message_id=f"hh{i}", device_id="infusion-pump-003", risk_score=score, ingested_at=_iso(ago)))
    c.portal.call(main.process, dict(base, message_id="hhold", device_id="infusion-pump-003", risk_score=99, ingested_at=_iso(3600 * 30)))
before = [p["score"] for p in main.history_points("infusion-pump-003", 60)["points"]]
assert 90 in before and 99 not in before, before
forget_everything()
with TestClient(main.app) as c:
    admin = c.post("/api/login", json={"username": "admin", "password": "admin123"}).json()["token"]
    after = c.get("/api/devices/infusion-pump-003/history?minutes=60", headers=H(admin)).json()
    assert [p["score"] for p in after["points"]] == before              # the chart is the same after a restart
    with psycopg.connect(URL, autocommit=True) as raw:                   # the 30-hour-old row was pruned at startup
        assert raw.execute("SELECT count(*) FROM risk_history WHERE score = 99").fetchone()[0] == 0

# ---- period summaries: long-range reads and the saved AI summary survive a restart ----
forget_everything()
with TestClient(main.app) as c:
    old = {"id": 9001, "device_id": "infusion-pump-001", "device_type": "infusion_pump", "unit": "ICU-3", "reasons": ["firmware_outdated"],
           "severity": "medium", "risk_score": 40, "tips": [], "at": "2026-01-01T00:00:00Z", "ack": None}
    new = dict(old, id=9002, at="2026-10-20T00:00:00Z")
    main.db.save_alert(old); main.db.save_alert(new)
    got = main.db.alerts_since("2026-10-01T00:00:00Z")
    assert 9002 in [a["id"] for a in got] and 9001 not in [a["id"] for a in got], got   # reads beyond the 200 kept in memory
    entry = {"facts": {"x": 1}, "narrative": {"headline": "h", "findings": ["a", "b"]}, "source": "ai", "model": "m"}
    main.db.save_summary(7, 1234.5, entry)
    main.db.save_summary(7, 2234.5, entry)                                               # replaces, does not duplicate
    assert count("summaries") == 1
main.summary_cache.clear()
forget_everything()
with TestClient(main.app) as c:
    assert main.summary_cache[7]["generated_at"] == 2234.5 and main.summary_cache[7]["narrative"]["headline"] == "h"

# ---- a database failure mid-run must not stop monitoring ----
with TestClient(main.app) as c:
    main.db.close()
    c.portal.call(main.process, dict(base, message_id="m5", vulnerability_flags=["firmware_outdated"]))
    assert main.devices["infusion-pump-001"]["flags"] == ["firmware_outdated"]

# ---- database unreachable at startup: run in memory, say so ----
forget_everything()
main.DATABASE_URL = "postgresql://nobody@127.0.0.1:1/none"
main.db = None
with TestClient(main.app) as c:
    h = c.get("/health").json()
    assert h["persistence"] == "memory" and h["database_error"] is None
    c.portal.call(main.process, base)
    assert len(main.devices) == 1
print("all persistence checks passed")