#!/usr/bin/env bash
# Serve data/ier_bi over HTTP on port 8766 so Power BI Desktop (IER_BI.pbip) can refresh directly.
cd "$(dirname "$0")/.."
mkdir -p data/ier_bi
PORT="${IER_BI_PORT:-8766}"
if curl -sf "http://localhost:${PORT}/" >/dev/null 2>&1; then
  echo "IER BI server is already running on http://localhost:${PORT}/"
  exit 0
fi
echo "Serving IER BI data from $(pwd)/data/ier_bi on http://localhost:${PORT}/"
exec "$(dirname "$0")/../.venv/bin/python" -m http.server "$PORT" --bind 0.0.0.0 --directory data/ier_bi
