# Reset EET pipeline state on Windows
Set-Location (Split-Path $PSScriptRoot -Parent)
python scripts\run_eet_windows.py --reset
