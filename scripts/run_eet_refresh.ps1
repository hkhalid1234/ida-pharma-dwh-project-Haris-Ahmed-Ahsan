# Trigger one EET pipeline run on Windows: .\scripts\run_eet_refresh.ps1 0|1|2
param([int]$RefreshNo = 0)
Set-Location (Split-Path $PSScriptRoot -Parent)
python scripts\run_eet_windows.py --refresh $RefreshNo
