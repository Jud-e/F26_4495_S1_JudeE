# Starts the whole stack, opens the dashboard, and sends simulator traffic.
# Run from the project root:  .\run-demo.ps1   (or .\run-demo.ps1 -Count 200)
#   -Clean     wipe Kafka/Postgres data first (fresh alerts, fresh audit log)
#   -Frontend  rebuild the React app on this machine first (needs Node)
#   -NoAi      skip the AI-written summary (template wording only)
#   -NoSeed    skip seeding a month of synthetic history for the summary
#   -AiWaitMinutes N   how long to wait for the local model to download (default 20)
#   -SimOnly   do not touch the stack; just send simulator traffic again (sets the certificate and token for you)
#              e.g.  .\run-demo.ps1 -SimOnly -Count 200 -AnomalyChance 0.3
#
# The AI summary is best effort: if the model cannot be started or downloaded, the demo carries on and the
# summary card shows its template wording (and says so). Nothing else depends on it.
param([int]$Count = 60, [double]$AnomalyChance = 0.2, [switch]$Clean, [switch]$Frontend,
      [switch]$NoAi, [switch]$NoSeed, [switch]$SimOnly, [int]$AiWaitMinutes = 20)
$ErrorActionPreference = "Stop"

function Quiet([scriptblock]$Block) {
    # Run a command that may write to stderr or fail without stopping the script.
    $old = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    try { & $Block } catch { } finally { $ErrorActionPreference = $old }
}
function DotEnv([string]$Name) {
    $line = Get-Content .env | Where-Object { $_ -match "^\s*$Name\s*=" } | Select-Object -First 1
    if ($line) { return ($line -split '=', 2)[1].Trim() } else { return "" }
}

if (-not (Get-Command mkcert -ErrorAction SilentlyContinue)) {
    throw "mkcert not found. See the TLS setup section of the README."
}
$env:REQUESTS_CA_BUNDLE = Join-Path (mkcert -CAROOT) "rootCA.pem"

# The simulator derives each device's token from GATEWAY_API_TOKEN in .env (the same secret the gateway uses).
if (-not (Test-Path .env)) { throw ".env not found. Copy .env.example to .env and set POSTGRES_PASSWORD and GATEWAY_API_TOKEN." }
$env:GATEWAY_API_TOKEN = DotEnv "GATEWAY_API_TOKEN"
if (-not $env:GATEWAY_API_TOKEN) { throw "GATEWAY_API_TOKEN is missing from .env (see .env.example)." }
$pgPassword = DotEnv "POSTGRES_PASSWORD"

function Send-Traffic {
    # The simulator needs the "requests" package. Install it if it is missing (pip may need the Windows certificate store).
    Quiet { python -c "import requests" 2>$null }
    if ($global:LASTEXITCODE -ne 0) {
        Write-Host "Installing the simulator's dependency (requests)..."
        Quiet { python -m pip install -r ingestion/requirements.txt --use-feature=truststore 2>$null }
        if ($global:LASTEXITCODE -ne 0) { Quiet { python -m pip install -r ingestion/requirements.txt } }
        Quiet { python -c "import requests" 2>$null }
        if ($global:LASTEXITCODE -ne 0) { throw "Could not install requests. Run: python -m pip install -r ingestion/requirements.txt" }
    }
    # REQUESTS_CA_BUNDLE and GATEWAY_API_TOKEN were set above, so the simulator trusts the certificate and signs its tokens.
    python ingestion/simulate_devices.py --count $Count --anomaly-chance $AnomalyChance
}

if ($SimOnly) { Send-Traffic; exit }

if ($Frontend) {
    Push-Location dashboard-api\frontend
    npm install --no-audit --no-fund
    if ($LASTEXITCODE -ne 0) { Pop-Location; throw "npm install failed" }
    npm run build
    if ($LASTEXITCODE -ne 0) { Pop-Location; throw "npm run build failed" }
    Pop-Location
}

if ($Clean) {
    docker compose down -v
    if ($LASTEXITCODE -ne 0) { throw "docker compose down failed. Is Docker Desktop running?" }
}

# ---- start the stack (with the local model when possible) ----
$aiOn = $false
if (-not $NoAi) {
    # These override .env for this run only, so .env does not have to be edited.
    $env:OLLAMA_URL = "http://ollama:11434"
    if (-not $env:OLLAMA_MODEL) { $env:OLLAMA_MODEL = "llama3.2:3b" }
    Write-Host "Starting the stack with the local AI model (profile ai)..."
    Quiet { docker compose --profile ai up --build -d }
    if ($global:LASTEXITCODE -eq 0) { $aiOn = $true }
    else { Write-Warning "Could not start the AI services (image pull or build failed). Continuing without the AI summary." }
}
if (-not $aiOn) {
    $env:OLLAMA_URL = ""
    docker compose up --build -d
    if ($LASTEXITCODE -ne 0) { throw "docker compose failed. Is Docker Desktop running?" }
}

Write-Host "Waiting for the gateway..."
$ready = $false
for ($i = 0; $i -lt 60 -and -not $ready; $i++) {
    try { Invoke-WebRequest https://localhost:8000/health -UseBasicParsing | Out-Null; $ready = $true }
    catch { Start-Sleep -Seconds 2 }
}
if (-not $ready) { throw "Gateway did not come up. Check: docker compose logs gateway" }

# ---- seed a month of synthetic history so the 7 and 30 day summaries have something to describe ----
if (-not $NoSeed) {
    try {
        Write-Host "Waiting for the dashboard database..."
        $dbReady = $false
        for ($i = 0; $i -lt 40 -and -not $dbReady; $i++) {
            try { if ((Invoke-RestMethod http://localhost:8100/health).persistence -eq "postgres") { $dbReady = $true } } catch { }
            if (-not $dbReady) { Start-Sleep -Seconds 3 }
        }
        if (-not $dbReady) { throw "dashboard database not ready" }
        Quiet { python -c "import psycopg" 2>$null }
        if ($global:LASTEXITCODE -ne 0) {
            Write-Host "Installing psycopg for the seed script..."
            Quiet { python -m pip install "psycopg[binary]" --use-feature=truststore 2>$null }
            if ($global:LASTEXITCODE -ne 0) { Quiet { python -m pip install "psycopg[binary]" } }
            Quiet { python -c "import psycopg" 2>$null }
            if ($global:LASTEXITCODE -ne 0) { throw "psycopg could not be installed" }
        }
        $env:DATABASE_URL = "postgresql://medguard:$pgPassword@localhost:5432/medguard"
        python dashboard-api/seed_demo_history.py
        if ($LASTEXITCODE -ne 0) { throw "seed script failed" }
        Remove-Item Env:DATABASE_URL -ErrorAction SilentlyContinue
        docker compose restart dashboard-api | Out-Null          # reload the seeded history
        for ($i = 0; $i -lt 30; $i++) {
            try { if ((Invoke-RestMethod http://localhost:8100/health).persistence -eq "postgres") { break } } catch { }
            Start-Sleep -Seconds 2
        }
    } catch {
        Write-Warning "Skipped the demo history ($($_.Exception.Message)). The summary will only describe this run."
    }
}

# ---- wait for the model to download, then warm up the summary ----
if ($aiOn) {
    Write-Host "Waiting for the AI model to download (first run is about 2 GB, up to $AiWaitMinutes minutes)..."
    $modelReady = $false; $modelFailed = $false
    $deadline = (Get-Date).AddMinutes($AiWaitMinutes); $tick = 0
    while ((Get-Date) -lt $deadline -and -not $modelReady -and -not $modelFailed) {
        $state = ""
        Quiet { $script:state = (docker inspect -f "{{.State.Status}}|{{.State.ExitCode}}" ollama-init 2>$null) }
        if ($state -eq "exited|0") { $modelReady = $true }
        elseif ($state -like "exited|*") { $modelFailed = $true }
        else {
            if ($tick % 6 -eq 0) { Quiet { $last = (docker logs --tail 1 ollama-init 2>&1); if ($last) { Write-Host "  $last" } } }
            Start-Sleep -Seconds 5; $tick++
        }
    }
    if ($modelFailed) {
        Write-Warning "The model download failed. Continuing with the template summary."
        $aiOn = $false
    } elseif (-not $modelReady) {
        Write-Warning "The model is still downloading. The demo starts now; the summary shows template wording until the model is ready."
    }
    if ($aiOn -and $modelReady) {
        try {
            $login = Invoke-RestMethod -Method Post -Uri http://localhost:8100/api/login -ContentType "application/json" -Body '{"username":"admin","password":"admin123"}'
            $h = @{ Authorization = "Bearer $($login.token)" }
            Write-Host "Asking the model for the first summary (this can take a minute on a laptop)..."
            foreach ($d in 30, 7) { Invoke-RestMethod -Uri "http://localhost:8100/api/summary?days=$d" -Headers $h | Out-Null }
            $src = "template"
            for ($i = 0; $i -lt 60 -and $src -ne "ai"; $i++) {
                $r = Invoke-RestMethod -Uri "http://localhost:8100/api/summary?days=7" -Headers $h
                $src = $r.source
                if ($r.ai.status -eq "failed") { break }
                if ($src -ne "ai") { Start-Sleep -Seconds 5 }
            }
            if ($src -eq "ai") { Write-Host "AI summary is ready." }
            else { Write-Warning "The model did not produce a summary in time. The card will show the template wording." }
        } catch {
            Write-Warning "Could not warm up the AI summary ($($_.Exception.Message)). The card will show the template wording."
        }
    }
}
if (-not $aiOn -and -not $NoAi) {
    # Switch the dashboard back to plain template mode and stop the model containers.
    $env:OLLAMA_URL = ""
    Quiet { docker compose up -d dashboard-api | Out-Null }
    Quiet { docker compose --profile ai stop ollama ollama-init | Out-Null }
}

Start-Process "http://localhost:8100"
Send-Traffic