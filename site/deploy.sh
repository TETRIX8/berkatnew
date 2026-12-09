#!/usr/bin/env bash
# Runs on the server inside /opt/berkatnew after files are uploaded.
set -euo pipefail
cd /opt/berkatnew
mkdir -p data web/assets/vendor caddy_data caddy_config
if [ ! -s web/assets/vendor/three.module.min.js ]; then
  curl -fsSL https://cdn.jsdelivr.net/npm/three@0.169.0/build/three.module.min.js -o web/assets/vendor/three.module.min.js
fi
# cache-busting version for css/js
V=$(cat web/assets/*.js web/assets/*.css | sha1sum | cut -c1-10)
sed -i "s/__V__/$V/g" web/index.html
docker compose up -d --build --remove-orphans
docker image prune -f >/dev/null 2>&1 || true
docker compose ps
