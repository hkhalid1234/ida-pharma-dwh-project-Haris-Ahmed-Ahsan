# Serve data\eet_bi over HTTP on port 8767 so Power BI Desktop (EET_BI.pbip) can refresh directly.
Set-Location (Split-Path $PSScriptRoot -Parent)
New-Item -ItemType Directory -Force -Path data\eet_bi | Out-Null
$port = if ($env:EET_BI_PORT) { $env:EET_BI_PORT } else { 8767 }
Write-Host "Serving EET BI data from $((Get-Location).Path)\data\eet_bi on http://localhost:$port/"
python -m http.server $port --bind 127.0.0.1 --directory data\eet_bi
