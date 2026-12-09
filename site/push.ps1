# Upload the site to the server and apply. Usage: .\push.ps1 [-App] [-Crawler]
#   (no flags)  frontend only: web/ is served live, no restart needed
#   -App        also rebuild/restart the web container
#   -Crawler    also restart the crawler (interrupts a running full crawl)
param([switch]$App, [switch]$Crawler)
$ErrorActionPreference = 'Stop'
$h = 'root@45.90.16.220'
$root = $PSScriptRoot
scp -q -r "$root\app" "$root\web" "$root\Dockerfile" "$root\docker-compose.yml" "$root\Caddyfile" "$root\deploy.sh" "${h}:/opt/berkatnew/"
$svc = @()
if ($App) { $svc += 'app' }
if ($Crawler) { $svc += 'crawler' }
$up = if ($svc.Count) { "docker compose up -d --build --no-deps $($svc -join ' ') 2>&1 | tail -2" } else { 'true' }
# Windows PowerShell 5.1 mangles embedded double quotes in native args: only single quotes below
$cmd = "cd /opt/berkatnew && sed -i 's/\r`$//' app/*.py app/*.txt web/index.html web/assets/*.js web/assets/*.css docker-compose.yml deploy.sh Caddyfile && V=`$(cat web/assets/*.js web/assets/*.css | sha1sum | cut -c1-10) && sed -i s/__V__/`$V/g web/index.html && $up && echo deployed v=`$V"
ssh $h $cmd
