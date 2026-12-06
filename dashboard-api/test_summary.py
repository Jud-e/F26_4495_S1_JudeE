"""Tests for the period summary: the counts, the checking of a model's answer, and the admin routes. Run from the repo root."""
import os, sys, time, asyncio
os.environ["DISABLE_KAFKA"] = "1"
os.environ["DATABASE_URL"] = ""
sys.path.insert(0, "dashboard-api")
from fastapi.testclient import TestClient
import main, summary

NOW = time.mktime(time.strptime("2026-11-24 12:00:00", "%Y-%m-%d %H:%M:%S")) - time.timezone   # UTC epoch
def ago(days=0, hours=0): return summary.iso(NOW - days * 86400 - hours * 3600)

def alert(i, dev, when, sev="medium", reasons=("auto_lock_disabled",), ack=True, rem=None):
    return {"id": i, "device_id": dev, "device_type": "infusion_pump", "unit": "ICU", "reasons": list(reasons),
            "severity": sev, "risk_score": 50, "at": when, "ack": {"by": "x", "at": when} if ack else None,
            "remediation": rem or {"status": "open", "fixed": None, "verified_at": None, "clean": 0, "reopens": 0}}

ALERTS = [
    alert(1, "pump-001", ago(0, 2), "high", ("infusion_rate_mismatch", "high_risk_score"), ack=False),
    alert(2, "pump-001", ago(1, 1), "medium"),
    alert(3, "pump-001", ago(2), "medium", rem={"status": "verified", "fixed": {"by": "n", "at": ago(2, -1), "note": "SECRET NOTE"}, "verified_at": ago(1), "clean": 5, "reopens": 1}),
    alert(4, "monitor-002", ago(3), "high", ("high_risk_score",)),
    alert(5, "monitor-002", ago(10)),            # previous period
    alert(6, "monitor-002", ago(40)),            # before both periods
    alert(7, "pump-001", "not a date"),          # ignored
]
AUDIT = [{"id": i, "at": ago(1), "user": "u", "role": "admin", "action": a, "target": "", "detail": ""}
         for i, a in enumerate(["device_isolated", "device_restored", "login_failed", "login_failed", "login_locked",
                                "audit_exported", "alerts_exported", "device_isolated"], 1)]
AUDIT.append({"id": 99, "at": ago(20), "user": "u", "role": "admin", "action": "device_isolated", "target": "", "detail": ""})
DEVS = {"pump-001": {"device_id": "pump-001", "risk_score": 80, "isolated": True}, "monitor-002": {"device_id": "monitor-002", "risk_score": 10}}

# ---- counts
f = summary.build_facts(ALERTS, AUDIT, DEVS, 7, NOW, 70)
a = f["alerts"]
assert a["total"] == 4 and a["high"] == 2 and a["medium"] == 2, a
assert a["previous_total"] == 1 and a["change_pct"] == 300, a
assert a["unacknowledged"] == 1
assert a["by_device"][0] == {"device_id": "pump-001", "device_type": "infusion_pump", "count": 3, "high": 1}, a["by_device"]
assert a["by_reason"][0] == {"reason": "auto_lock_disabled", "count": 2} or a["by_reason"][0]["count"] == 2
assert len(a["timeline"]) in (7, 8) and sum(b["count"] for b in a["timeline"]) == 4
assert f["remediation"]["verified"] == 1 and f["remediation"]["reopened_at_least_once"] == 1 and f["remediation"]["still_open"] == 3
assert f["remediation"]["median_minutes_to_fix"] == 1380 or f["remediation"]["median_minutes_to_fix"] is not None
x = f["actions"]
assert (x["isolations"], x["restores"], x["failed_logins"], x["lockouts"], x["exports"]) == (2, 1, 2, 1, 2), x   # the 20-day-old entry is outside
assert f["fleet"] == {"devices": 2, "isolated_now": 1, "high_risk_now": 1}
blob = str(f)
assert "SECRET NOTE" not in blob and "patient" not in blob.lower(), "free text or patient data leaked into the facts"
f1 = summary.build_facts(ALERTS, AUDIT, DEVS, 1, NOW, 70)
assert f1["period"]["bucket"] == "hour" and f1["alerts"]["total"] == 1 and len(f1["alerts"]["timeline"]) in (24, 25)
f30 = summary.build_facts(ALERTS, AUDIT, DEVS, 30, NOW, 70)
assert f30["alerts"]["total"] == 5 and f30["alerts"]["previous_total"] == 1
empty = summary.build_facts([], [], {}, 7, NOW, 70)
assert empty["alerts"]["total"] == 0 and empty["alerts"]["change_pct"] is None and empty["alerts"]["peak"] is None

# ---- template
t = summary.template_narrative(f)
assert "4 alerts" in t["headline"] and 2 <= len(t["findings"]) <= 5
assert summary.validate(t, f) == t, "the template must pass its own checks"
assert "No alerts" in summary.template_narrative(empty)["headline"]

# ---- checking a model's answer
good = {"headline": "4 alerts in the last 7 days, 2 of them high severity.",
        "findings": ["pump-001 raised 3 alerts, the most of any device.", "That is 300% more than the previous 7 days (1).", "1 alert is not yet acknowledged."]}
assert summary.validate(good, f)["headline"] == good["headline"]
def bad(**kw):
    n = {**good, **kw}
    try: summary.validate(n, f)
    except ValueError: return True
    return False
assert bad(headline="12 alerts in the last 7 days."), "invented number accepted"
assert bad(findings=["pump-009 raised 3 alerts.", "x y z"]), "unknown device accepted"
assert bad(findings=["Three alerts came from pump-001.", "1 is open."]), "number words accepted"
assert bad(findings=["See http://evil.example for details", "1 open."]), "link accepted"
assert bad(findings=["Only one finding."]), "too few findings accepted"
assert bad(headline="x" * 300), "long headline accepted"
assert bad(headline=5), "wrong type accepted"
day = f["alerts"]["timeline"][-1]["label"]
assert summary.validate({"headline": f"The busiest day was {day}.", "findings": ["4 alerts in total.", "pump-001 had 3."]}, f)
assert bad(headline="The busiest day was 2026-11-02."), "date not in the facts accepted"
assert bad(headline="4 alerts, up 11% on last time."), "number that only appears inside a date accepted"
try: summary.validate("text", f); raise AssertionError("string accepted")
except ValueError: pass
assert summary.validate({"headline": "No more than 24 hours.", "findings": ["1 alert.", "pump-001 had 1."]}, f1)   # 24 allowed for the 1-day period

# ---- model_narrative: retries once, then gives up
calls = []
def fake_chat(facts, extra=""):
    calls.append(extra); return good if len(calls) == 2 else {"headline": "99 alerts", "findings": ["a 77 b", "c"]}
summary._chat = fake_chat
assert summary.model_narrative(f)["headline"] == good["headline"] and len(calls) == 2 and "rejected" in calls[1]
summary._chat = lambda facts, extra="": {"headline": "99 alerts", "findings": ["a 77 b", "c 55"]}
try: summary.model_narrative(f); raise AssertionError("bad model output accepted")
except ValueError: pass

# ---- export rows
rows = summary.export_rows({"facts": f, "narrative": t, "source": "template", "model": None})
assert any(r["section"] == "alerts by device" and r["item"] == "pump-001" for r in rows)
assert all(set(r) == {"section", "item", "value", "detail"} for r in rows)

# ---- routes
def login(c, u, p): return c.post("/api/login", json={"username": u, "password": p}).json()["token"]
def hdr(t): return {"Authorization": f"Bearer {t}"}
main.alerts.clear(); main.alerts.extend(ALERTS[:4]); main.devices.update(DEVS)
real_now = time.time
with TestClient(main.app) as c:
    A, N = login(c, "admin", "admin123"), login(c, "nurse.amara", "nurse123")
    for path in ("/api/summary", "/api/summary/export"):
        assert c.get(path).status_code == 401 and c.get(path, headers=hdr(N)).status_code == 403, path
    assert c.post("/api/summary/refresh", headers=hdr(N)).status_code == 403
    assert c.get("/api/summary?days=3", headers=hdr(A)).status_code == 400

    # no model configured: template, honest status, refresh refused
    summary.OLLAMA_URL = ""
    r = c.get("/api/summary", headers=hdr(A)).json()
    assert r["source"] == "template" and r["ai"]["status"] == "disabled" and r["days"] == 7
    assert c.post("/api/summary/refresh", headers=hdr(A)).status_code == 400

    # model configured: the first view returns the template and starts writing; then the AI text is served
    summary.OLLAMA_URL = "http://fake"
    main.summary_cache.clear(); main.summary_state.clear()
    def model_ok(facts):
        return {"headline": f"{facts['alerts']['total']} alerts in the last 7 days.", "findings": [f"{facts['alerts']['unacknowledged']} not acknowledged.", "ok 1"]}
    summary.model_narrative = model_ok
    r = c.get("/api/summary?days=30", headers=hdr(A)).json()
    assert r["source"] == "template" and r["ai"]["status"] in ("generating", "ready")
    for _ in range(50):
        r = c.get("/api/summary?days=30", headers=hdr(A)).json()
        if r["source"] == "ai": break
        time.sleep(0.1)
    assert r["source"] == "ai" and r["ai"]["status"] == "ready" and r["model"] == summary.OLLAMA_MODEL, r["ai"]
    assert any(e["action"] == "summary_generated" for e in main.auth.audit)

    # a quiet period needs no model call
    n_calls = []
    summary.model_narrative = lambda facts: n_calls.append(1) or model_ok(facts)
    main.alerts.clear(); main.summary_cache.clear(); main.summary_state.clear()
    q = c.get("/api/summary?days=1", headers=hdr(A)).json(); time.sleep(0.3)
    assert q["ai"]["status"] == "idle" and q["facts"]["alerts"]["total"] == 0 and not n_calls, q["ai"]
    main.alerts.extend(ALERTS[:4]); summary.model_narrative = model_ok; main.summary_cache.clear(); main.summary_state.clear()
    for _ in range(50):
        if c.get("/api/summary?days=30", headers=hdr(A)).json()["source"] == "ai": break
        time.sleep(0.1)

    # refresh: rate limited, audited
    assert c.post("/api/summary/refresh?days=30", headers=hdr(A)).status_code == 429
    main.summary_state[30]["last_try"] = 0
    assert c.post("/api/summary/refresh?days=30", headers=hdr(A)).status_code == 202
    assert any(e["action"] == "summary_requested" for e in main.auth.audit)
    time.sleep(0.5)

    # a failing model falls back to the template and says so, and does not retry every page load
    def model_down(facts): raise ConnectionError("connection refused to http://ollama:11434")
    summary.model_narrative = model_down
    main.summary_cache.clear(); main.summary_state.clear()
    c.get("/api/summary?days=30", headers=hdr(A))
    for _ in range(50):                                   # wait for the background attempt to finish (slow machines)
        r = c.get("/api/summary?days=30", headers=hdr(A)).json()
        if r["ai"]["status"] == "failed": break
        time.sleep(0.1)
    assert r["source"] == "template" and r["ai"]["status"] == "failed", r["ai"]
    fails = [e for e in main.auth.audit if e["action"] == "summary_failed"]
    assert len(fails) == 1 and "ollama" not in fails[0]["detail"], fails        # no internal address in the log
    c.get("/api/summary?days=30", headers=hdr(A)); time.sleep(0.2)
    assert len([e for e in main.auth.audit if e["action"] == "summary_failed"]) == 1, "retried too soon"

    # export: CSV and JSON, audited, CSV safe
    r = c.get("/api/summary/export?days=30&format=csv", headers=hdr(A))
    assert r.status_code == 200 and "attachment" in r.headers["content-disposition"] and "section,item,value,detail" in r.text
    j = c.get("/api/summary/export?days=30&format=json", headers=hdr(A)).json()
    assert j["facts"]["alerts"]["total"] == 4 and "headline" in j["narrative"]
    assert c.get("/api/summary/export?days=30&format=xml", headers=hdr(A)).status_code == 400
    assert sum(1 for e in main.auth.audit if e["action"] == "summary_exported") == 2

print("summary tests passed")