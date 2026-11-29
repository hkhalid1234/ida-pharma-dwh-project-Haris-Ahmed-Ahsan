#!/usr/bin/env bash
# Serves data/bi/ (the CSVs written by the Airflow bi_export task) so Power BI can load and refresh them.
# Power BI on the same Windows PC (or Windows + WSL2) uses http://localhost:8765/ (the project default);
# Power BI in a UTM Windows VM on a Mac uses http://192.168.64.1:8765/ (Transform data > Edit parameters > DataFolder).
cd "$(dirname "$0")/.." || exit 1
echo "Serving data/bi on port 8765 (Ctrl-C to stop)"
exec .venv/bin/python -m http.server 8765 --bind 0.0.0.0 --directory data/bi
