"""
Seed about a month of SYNTHETIC alert and audit history so the admin summary has something to describe in a demo.

    DATABASE_URL=postgresql://medguard:<password>@localhost:5432/medguard python dashboard-api/seed_demo_history.py
    ... seed_demo_history.py --clear        remove the seeded rows again

Seeded rows use NEGATIVE ids, so they never collide with real ones, sort before them, and `--clear` removes exactly them.
The random generator is seeded, so every run produces the same history. Nothing here is real data.
"""
import os
import random
import sys
import time
from datetime import datetime, timezone

import psycopg
from psycopg.types.json import Jsonb

DEVICES = [("infusion-pump-001", "infusion_pump", "ICU-3"), ("infusion-pump-002", "infusion_pump", "ICU-3"),
           ("cardiac-monitor-001", "cardiac_monitor", "ICU-1"), ("cardiac-monitor-002", "cardiac_monitor", "ICU-1"),
           ("pulse-ox-001", "pulse_oximeter", "WARD-2")]
FLAGS = ["auto_lock_disabled", "default_credentials_unchanged", "firmware_outdated", "tls_disabled", "infusion_rate_mismatch"]
WEIGHT = {"infusion-pump-001": 5, "infusion-pump-002": 2, "cardiac-monitor-001": 3, "cardiac-monitor-002": 1, "pulse-ox-001": 2}
NURSE = {"infusion": "nurse.amara", "pulse": "nurse.amara", "cardiac": "nurse.ben"}


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def main() -> None:
    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("Set DATABASE_URL (see the usage at the top of this file).")
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("DELETE FROM alerts WHERE id < 0")
        conn.execute("DELETE FROM audit_log WHERE id < 0")
        if "--clear" in sys.argv:
            print("removed seeded history"); return
        rnd, now = random.Random(2026), time.time()
        a_id = a_audit = 0
        events = []                                   # (time, kind, payload), built first so ids follow time order
        for day in range(30, 0, -1):
            n = rnd.choice([0, 1, 1, 2, 3]) + (4 if day in (3, 4) else 0)       # a spike a few days ago
            for _ in range(n):
                dev = rnd.choices(DEVICES, [WEIGHT[d[0]] for d in DEVICES])[0]
                flags = [rnd.choice(FLAGS[:4])] if dev[1] != "infusion_pump" or rnd.random() < 0.7 else ["infusion_rate_mismatch"]
                if day in (3, 4) and dev[0] == "infusion-pump-001":
                    flags = ["firmware_outdated", "tls_disabled"]
                events.append((now - day * 86400 + rnd.randint(0, 80000), "alert", (dev, flags)))
        events.sort(key=lambda e: e[0])
        for t, _, (dev, flags) in events:
            a_id -= 1
            high = "infusion_rate_mismatch" in flags or rnd.random() < (0.4 if now - t < 7 * 86400 else 0.2)
            reasons = flags + (["high_risk_score"] if high and "infusion_rate_mismatch" not in flags else [])
            nurse = NURSE[dev[0].split("-")[0]]
            age = (now - t) / 86400
            acked = rnd.random() < (0.95 if age > 1 else 0.6)
            fixed = acked and rnd.random() < (0.85 if age > 2 else 0.4)
            rem = {"status": "open", "fixed": None, "verified_at": None, "clean": 0, "reopens": 0}
            if fixed:
                ft = t + rnd.randint(600, 20000)
                reopened = rnd.random() < 0.12
                rem = {"status": "verified" if not reopened else "reopened", "fixed": {"by": nurse, "at": iso(ft), "note": "Seeded demo fix"},
                       "verified_at": iso(ft + 120) if not reopened else None, "clean": 5 if not reopened else 0, "reopens": 1 if reopened else 0}
            conn.execute(
                "INSERT INTO alerts (id, device_id, device_type, unit, reasons, severity, risk_score, tips, raised_at, ack_by, ack_at, explanations, remediation) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (a_id, dev[0], dev[1], dev[2], Jsonb(reasons), "high" if high else "medium", rnd.randint(72, 95) if high else rnd.randint(30, 60),
                 Jsonb([]), iso(t), nurse if acked else None, iso(t + 300) if acked else None, Jsonb([]), Jsonb(rem)))
            for who, role, action, tgt, when in (
                    [("system", "system", "alert_raised", dev[0], t)]
                    + ([(nurse, "nurse", "alert_ack", dev[0], t + 300)] if acked else [])
                    + ([(nurse, "nurse", "alert_fixed", dev[0], rem["fixed"] and t + 600)] if fixed else [])):
                a_audit -= 1
                conn.execute("INSERT INTO audit_log (id, logged_at, username, role, action, target, detail) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                             (a_audit, iso(when), who, role, action, tgt, "seeded demo history"))
            if high and rnd.random() < 0.35:
                a_audit -= 1
                conn.execute("INSERT INTO audit_log (id, logged_at, username, role, action, target, detail) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                             (a_audit, iso(t + 900), "admin", "admin", "device_isolated", dev[0], "seeded demo history"))
        for day in (2, 5, 9, 15):                      # a few failed-login bursts and exports
            for k in range(rnd.randint(1, 4)):
                a_audit -= 1
                conn.execute("INSERT INTO audit_log (id, logged_at, username, role, action, target, detail) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                             (a_audit, iso(now - day * 86400 + k * 20), "unknown", "none", "login_failed", "", "seeded demo history"))
        print(f"seeded {-a_id} alerts and {-a_audit} audit entries over the last 30 days. Restart dashboard-api, then open the admin overview.")


if __name__ == "__main__":
    main()
