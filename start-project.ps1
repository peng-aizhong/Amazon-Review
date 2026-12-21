# start-project.ps1 - Unified project entry
# Kills existing backend/frontend processes first, then starts fresh.
# Usage:
#   .\start-project.ps1              # start backend(8085) + frontend(5173)
#   .\start-project.ps1 -BackendOnly
#   .\start-project.ps1 -FrontendOnly

param(
    [switch]$BackendOnly,
    [switch]$FrontendOnly
)

$ErrorActionPreference = "Stop"
$env:JAVA_HOME = "D:\jdk21\jdk-21.0.11"

function Stop-Port($port, $name) {
    $conns = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
    foreach ($c in $conns) {
        $proc = Get-Process -Id $c.OwningProcess -ErrorAction SilentlyContinue
        if ($proc) {
            Write-Host "[stop] killing $name pid=$($proc.Id) port=$port"
            Stop-Process -Id $proc.Id -Force -Confirm:$false
        }
    }
    Start-Sleep -Seconds 1
}

# 1) kill old processes first
if (-not $FrontendOnly) { Stop-Port 8085 "backend" }
if (-not $BackendOnly)  { Stop-Port 5173 "frontend" }

# 2) start backend (Spring Boot :8085)
if (-not $FrontendOnly) {
    Write-Host "[start] backend -> http://localhost:8085/api/..."
    Start-Process -FilePath "powershell.exe" -ArgumentList @(
        "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command",
        "`$env:JAVA_HOME='D:\jdk21\jdk-21.0.11'; `$env:MAVEN_OPTS='--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED'; Set-Location 'D:\AmazonReviews\backend-springboot'; mvn spring-boot:run"
    ) -WindowStyle Minimized
}

# 3) start frontend (Vite :5173)
if (-not $BackendOnly) {
    Write-Host "[start] frontend -> http://localhost:5173"
    Start-Process -FilePath "powershell.exe" -ArgumentList @(
        "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command",
        "Set-Location 'D:\AmazonReviews\frontend\vue3-dashboard'; npm run dev"
    ) -WindowStyle Minimized
}

Write-Host "[done] started. wait 20-30s for services to be ready."
