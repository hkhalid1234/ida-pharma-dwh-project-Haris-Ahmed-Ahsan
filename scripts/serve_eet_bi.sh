#!/usr/bin/env bash
# Serve data/eet_bi over HTTP on port 8767 so Power BI Desktop (EET_BI.pbip) can refresh directly.
cd "$(dirname "$0")/.."
mkdir -p data/eet_bi
PORT="${EET_BI_PORT:-8767}"
if curl -sf "http://localhost:${PORT}/" >/dev/null 2>&1; then
  echo "EET BI server is already running on http://localhost:${PORT}/"
  exit 0
fi
echo "Serving EET BI data from $(pwd)/data/eet_bi on http://localhost:${PORT}/"
exec "$(dirname "$0")/../.venv/bin/python" -m http.server "$PORT" --bind 0.0.0.0 --directory data/eet_bi
