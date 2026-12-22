# start-project.ps1 - 一键启动（不依赖 Docker / 外网镜像）
# 默认只启动后端，界面由后端直接托管：
#   http://localhost:8085
#
# 用法：
#   .\start-project.ps1              # 后端(8085) 含前端界面  ← 推荐
#   .\start-project.ps1 -Dev         # 另开 Vite 热更新 :5173
#   .\start-project.ps1 -BackendOnly # 仅后端
#   .\start-project.ps1 -FrontendOnly# 仅 Vite

param(
    [switch]$BackendOnly,
    [switch]$FrontendOnly,
    [switch]$Dev
)

$ErrorActionPreference = "Stop"
$env:JAVA_HOME = "D:\jdk21\jdk-21.0.11"
$root = "D:\AmazonReviews"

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

# 1) 先杀旧进程
if (-not $FrontendOnly) { Stop-Port 8085 "backend" }
if (-not $BackendOnly)  { Stop-Port 5173 "frontend" }

# 2) 确保前端 dist 已构建（SpaWebConfig 托管该目录）
$dist = "$root\frontend\vue3-dashboard\dist\index.html"
if (-not (Test-Path $dist)) {
    Write-Host "[build] 前端 dist 不存在，自动构建..."
    Set-Location "$root\frontend\vue3-dashboard"
    if (-not (Test-Path "node_modules")) { npm install }
    npm run build
    Set-Location $root
}

# 3) 后端（含前端静态资源 → 打开 http://localhost:8085 即可）
if (-not $FrontendOnly) {
    $opens = "--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED"
    Write-Host "[start] backend -> http://localhost:8085  (含完整界面)"
    Start-Process -FilePath "powershell.exe" -ArgumentList @(
        "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command",
        "`$env:JAVA_HOME='D:\jdk21\jdk-21.0.11'; `$env:MAVEN_OPTS='$opens'; Set-Location '$root\backend-springboot'; mvn spring-boot:run"
    ) -WindowStyle Minimized
}

# 3) 可选：Vite 开发服（热更新）
if ($Dev -and -not $BackendOnly) {
    Write-Host "[start] frontend dev -> http://localhost:5173"
    Start-Process -FilePath "powershell.exe" -ArgumentList @(
        "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command",
        "Set-Location '$root\frontend\vue3-dashboard'; npm run dev"
    ) -WindowStyle Minimized
}

Write-Host ""
Write-Host "=========================================="
Write-Host " 启动中，请等 20~40 秒（首次编译更久）"
Write-Host " 浏览器打开:  http://localhost:8085"
if ($Dev) { Write-Host " 开发热更新:  http://localhost:5173" }
Write-Host "=========================================="
