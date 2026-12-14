#!/usr/bin/env bash
# Serve data/ai_bi over HTTP on port 8768 so Power BI Desktop (AI_BI.pbip) can refresh directly.
cd "$(dirname "$0")/.."
mkdir -p data/ai_bi
PORT="${AI_BI_PORT:-8768}"
if curl -sf "http://localhost:${PORT}/" >/dev/null 2>&1; then
  echo "AI BI server is already running on http://localhost:${PORT}/"
  exit 0
fi
echo "Serving AI BI data from $(pwd)/data/ai_bi on http://localhost:${PORT}/"
exec "$(dirname "$0")/../.venv/bin/python" -m http.server "$PORT" --bind 0.0.0.0 --directory data/ai_bi
