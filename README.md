# MedGuard

**A zero-trust guardian for connected medical devices.**

MedGuard watches the data that connected medical devices (infusion pumps, cardiac monitors, pulse oximeters) send to a hospital network. It checks who sent each message, scores how unusual it is, tells the right person in plain language, and lets an administrator cut a suspicious device off with one click. It needs no change to the devices themselves.

Course project for CSIS 4495 (Douglas College). Team: Jude Enuanwa (Team Lead) and Oghenefejiro (David) Agwere.

> This is a prototype. It uses **simulated devices and synthetic patient data only**, and sign-in is mocked. No real health data is handled.

![Admin overview](DocumentsAndReports/screenshots/02-overview.png)

## What it does

- **Verifies every message** at a zero-trust gateway: a per-device token, strict schema validation, rate limits, replay and timestamp checks, configuration and prescription checks, TLS.
- **Scores every message from 0 to 100** with an Isolation Forest plus a per-device-type normal-range check, and shows *why* (for example "Messages per minute = 701 (normal 1 to 6)"). A score of 70 or more raises an alert.
- **Tells the right person.** The administrator sees all devices, alerts and the audit log. A nurse sees only the devices assigned to them, with plain-language instructions and desktop notifications.
- **Acts.** One-click isolation, enforced by the gateway (it answers HTTP 403 for an isolated device).
- **Confirms fixes.** A nurse marks a weak setting fixed; MedGuard rechecks the device's next messages and marks the alert verified or reopens it.
- **Summarises.** An admin summary of the last 24 hours, 7 days or 30 days, with counts calculated in code. An optional local language model (Ollama) only words the counts, and its answer is checked against them.
- **Records everything** in an audit log, and exports alerts, the audit log, device risk history and the summary as CSV or JSON.

### What is new here

Most IoMT detection work evaluates a detector on its own. MedGuard connects zero-trust ingestion, explainable scoring, role-based alerting, a response action and a verified remediation loop, and it was attacked by its own authors: 54 repeatable attack scripts found 26 weaknesses, all fixed. The regulatory mapping (`docs/REGULATORY_MAPPING.md`) matches the design to FDA, Health Canada, BC and federal privacy requirements.

## How it works

```
simulated devices
      |  HTTPS + per-device token
      v
gateway (FastAPI): auth, limits, schema validation, config and prescription checks, isolation check
      |  accepted                                  refused -> Kafka: iomt.telemetry.rejected
      v
Kafka: iomt.telemetry.raw
      |
      v
stream consumer: 12 features, Isolation Forest + range check -> Kafka: iomt.telemetry.scored
                                                                      |
                                                                      v
                                       dashboard-api (FastAPI + WebSocket + Postgres)
                                       alerts, remediation recheck, role filtering, audit log,
                                       exports, AI summary  --isolate/restore--> Kafka: iomt.actions
                                                                      |            (gateway follows it)
                                                                      v
                                       React app: admin console / nurse station
```

### Tech stack

Docker Compose, Apache Kafka and Zookeeper, Python 3.12, FastAPI, Pydantic, PostgreSQL, scikit-learn (Isolation Forest, autoencoder), React 18, TypeScript and Vite, optional Ollama (`llama3.2:3b`).

---

## Installation: see the demo in about 15 minutes

These steps are for **Windows**. For macOS or Linux, use the manual commands in [Running the steps by hand](#running-the-steps-by-hand).

### What you need

| Tool | Notes |
|---|---|
| Docker Desktop | Must be **running** before you start. Check with `docker ps`. Needs WSL 2 and CPU virtualization on. |
| Git | To clone the repository. |
| Python 3.12 or newer | Runs the device simulator. |
| mkcert | Creates the local HTTPS certificate: `winget install FiloSottile.mkcert`, then reopen the terminal. |
| Node 20 or newer | Optional. Only to rebuild the React app on your machine (`-Frontend`). |

About 6 GB of free disk and 8 GB of RAM for Docker. The optional AI summary adds roughly 3 to 4 GB.

### 1. Clone

```powershell
git clone https://github.com/Jud-e/F26_4495_S1_JudeE.git
cd F26_4495_S1_JudeE
```

### 2. Create the certificate (once per machine)

```powershell
mkcert -install
cd gateway
mkcert -key-file key.pem -cert-file cert.pem localhost 127.0.0.1
cd ..
```

`key.pem` and `cert.pem` are git-ignored, so every person creates their own.

### 3. Create `.env` (once)

Copy `.env.example` to `.env` and set both values:

- `POSTGRES_PASSWORD`: any password you choose.
- `GATEWAY_API_TOKEN`: the master secret for device tokens, **at least 16 characters**. Generate one with `python -c "import secrets; print(secrets.token_urlsafe(32))"`.

Docker Compose refuses to start without them, and the gateway refuses to start on a short or default secret. `.env` is git-ignored: never commit it.

### 4. Install the simulator dependency (once)

```powershell
pip install -r ingestion/requirements.txt
```

### 5. Run everything

```powershell
.\run-demo.ps1
```

The script checks mkcert, builds and starts the Docker stack, waits for the gateway, opens the dashboard and runs the simulator. The first run builds the images, which takes a few minutes.

| Option | Effect |
|---|---|
| `-Count 200` | Number of simulated messages (default 60) |
| `-AnomalyChance 0.3` | Share of messages that are injected attacks (default 0.2) |
| `-Clean` | Wipes Kafka and Postgres data first, for fresh alerts and a fresh audit log |
| `-Frontend` | Rebuilds the React app on your machine first (needs Node) |

### 6. Open the dashboard

http://localhost:8100 and sign in with a demo account:

| Username | Password | Role | Sees |
|---|---|---|---|
| `admin` | `admin123` | Admin | All devices, alerts, audit log, access list, summary, Isolate and Restore |
| `nurse.amara` | `nurse123` | Nurse | Infusion pumps and pulse oximeters |
| `nurse.ben` | `nurse123` | Nurse | Cardiac monitors |

The demo accounts are hard-coded in `dashboard-api/auth.py` (mocked authentication).

### Running the steps by hand

```bash
docker compose up --build -d
export REQUESTS_CA_BUNDLE="$(mkcert -CAROOT)/rootCA.pem"     # PowerShell: $env:REQUESTS_CA_BUNDLE = "$(mkcert -CAROOT)\rootCA.pem"
export GATEWAY_API_TOKEN=<the value from your .env>
python ingestion/simulate_devices.py --count 60 --anomaly-chance 0.2
```

### Optional: the AI-written summary

The summary card always works. Without a model it uses fixed template wording. To have a local model write it (no API key, no data leaves your machine):

1. In `.env`, remove the `#` from `OLLAMA_URL=http://ollama:11434` and `OLLAMA_MODEL=llama3.2:3b`.
2. Start with the `ai` profile (the first start downloads the model, about 2 GB):
   ```powershell
   docker compose --profile ai up -d
   ```
3. Reload the dashboard. The card shows "Writing..." and then the model's text. If the model is off, slow or does not match the counts, the card falls back to the template and says so.

To give the summary a month of history to describe, seed synthetic data (`--clear` removes it again):

```powershell
$env:DATABASE_URL = "postgresql://medguard:<POSTGRES_PASSWORD>@localhost:5432/medguard"
python dashboard-api/seed_demo_history.py
```

### Services and ports

| Service | Address | Purpose |
|---|---|---|
| Dashboard | http://localhost:8100 | React app, dashboard API, WebSocket |
| Gateway | https://localhost:8000 | Device ingestion API (`/health` for status) |
| Kafka UI | http://localhost:8085 | Browse topics and messages |
| Postgres | localhost:5432 | Alerts, audit log, risk history |

Kafka, Zookeeper, Kafka UI and Postgres are published on this machine only.

### Stop and reset

```powershell
docker compose down        # stop, keep data
docker compose down -v     # stop and delete Kafka and Postgres data (fresh start)
```

The dashboard replays the scored topic from the start each time it launches, so old messages come back as alerts unless you reset.

### Troubleshooting

| Symptom | Fix |
|---|---|
| `failed to connect to the docker API ... dockerDesktopLinuxEngine` | Docker Desktop is not running. Start it and wait for the engine. |
| Docker says virtualization is not supported | Turn on CPU virtualization in the BIOS, then run `wsl --update`. |
| Simulator prints `CONN-ERROR` | `REQUESTS_CA_BUNDLE` or `GATEWAY_API_TOKEN` is not set in this terminal, or the stack is not up yet. |
| Simulator prints `REJECTED(401)` | `GATEWAY_API_TOKEN` differs from the one in `.env`. Restart the stack after changing `.env`. |
| Compose says `Set POSTGRES_PASSWORD in .env` | Create `.env` from `.env.example` and fill in both values. |
| `mkcert` is not recognised | Install it with winget and open a new terminal. |
| Dashboard says "Frontend not built" | `docker compose up --build -d dashboard-api`. |
| pip fails with `CERTIFICATE_VERIFY_FAILED` | `pip install --use-feature=truststore ...` |
| Gateway silently serves plain HTTP | The `--ssl-keyfile` and `--ssl-certfile` flags were dropped from the gateway `command:` in `docker-compose.yml` (see issue #4). |
| Old alerts on first load | Reset with `.\run-demo.ps1 -Clean`. |

---

## Using the product

The full guide, with screenshots of every screen, is in [`DocumentsAndReports/MedGuard_User_Guide.pdf`](DocumentsAndReports/MedGuard_User_Guide.pdf). A quick tour:

1. Sign in as `admin` in one window and as `nurse.amara` in a private window. In the nurse window click **Enable notifications**.
2. Let the simulator run. Alerts appear for the admin, and only for the matching nurse.
3. **Admin, Overview:** read the summary (24 hours, 7 days or 30 days) and export it.
4. **Admin, Devices:** watch each device's risk over time (15 minutes to 24 hours). Press **Isolate** on a device that scores 100. The simulator then prints `BLOCKED(403)` for it. Press **Restore** to let it back in.
5. **Nurse:** open an alert, read **What to do**, press **Acknowledge**, then **Mark fixed** and describe what you did. The system rechecks the device and marks the alert verified or reopens it.
6. **Admin, Audit log:** see every sign-in, alert, acknowledgement, fix, isolation and export. Filter, then **Export log**.

| Admin devices | Nurse station |
|---|---|
| ![Devices](DocumentsAndReports/screenshots/03-devices.png) | ![Nurse fix](DocumentsAndReports/screenshots/08-fixform.png) |

## Tests and attack scripts

```powershell
pip install -r gateway/requirements.txt -r dashboard-api/requirements.txt -r ml/requirements.txt pytest httpx
python -m pytest gateway/test_gateway.py stream ml -q     # 28 + 12 + 16 tests, no services needed
python dashboard-api/test_dash.py
python dashboard-api/test_summary.py
python security/run_pentest.py                              # every attack prints DEFENDED or VULNERABLE
```

`dashboard-api/test_persistence.py` needs a Postgres database whose name ends in `_test`. It creates it if missing and refuses to run against any other database.

## Project structure

```
gateway/            FastAPI gateway: auth, validation, limits, isolation, TLS
ingestion/          Device simulator and ground-truth log
stream/             Preprocessing (12 features) and the Kafka consumer that scores
ml/                 Isolation Forest, range check, autoencoder, training and evaluation
dashboard-api/      Dashboard API, Postgres store, AI summary, tests, and the React app
  frontend/         Vite + React + TypeScript source
security/           Attack scripts, results and PENTEST.md
sbom/               Software bill of materials (CycloneDX)
data/               Synthetic patient registry
DocumentsAndReports/screenshots/               Regulatory mapping and screenshots
DocumentsAndReports/  Proposal, progress reports, final report, slides, user guide
docker-compose.yml  The whole stack
run-demo.ps1        One-command start
```

## Security, in brief

- **Device tokens.** Each device authenticates with the HMAC-SHA256 of its ID under the master secret `GATEWAY_API_TOKEN`. Print one with `python gateway/provision_token.py <device-id>`.
- **Gateway limits.** 16 KB body cap, strict identifier patterns, no NaN or Infinity, timestamps within 5 minutes, replayed `message_id` refused, 120 messages a minute per device, lockout after 10 bad tokens a minute. Refused messages from authenticated devices are copied to `iomt.telemetry.rejected`.
- **Dashboard.** Sign-in lockout, 8-hour sessions, content security policy and other browser headers, admin-only summary routes.
- **Fail closed.** The gateway answers 503 until its isolation list is loaded and refuses to start with a weak secret.

Results, fixes and residual risks: `security/PENTEST.md`. Requirement-by-requirement mapping to FDA, Health Canada and Canadian privacy law: [Regulatory Mapping](DocumentsAndReports/standards_mapping.pdf).

### Limitations

- Sign-in is mocked: accounts are hard-coded and sessions live in memory.
- Administrators can see patient IDs, and there is no retention limit on alerts and the audit log.
- Kafka inside the Docker network has no authentication; the dashboard is served over plain HTTP in the demo.
- Detection is tested on simulated, large attacks only. Subtle in-range attacks would be missed.
- Only synthetic data is used. Real health data would add privacy requirements (PIPEDA, BC PIPA) that this prototype does not address.

## Documents

Everything required for the course is in `DocumentsAndReports/`: proposal, progress reports 1 to 4, mid-course report, final report, presentation slides and the user guide.