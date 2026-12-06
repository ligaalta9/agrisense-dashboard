@echo off
title AGRI-SENSE SERVER ^& TUNNEL
cd /d "%~dp0"
echo [1/3] Menjalankan Cloudflare Tunnel...
if exist cf.log del cf.log
start "Cloudflare Tunnel" cmd /c ""C:\Program Files (x86)\cloudflared\cloudflared.exe" tunnel --url http://localhost:5000 > cf.log 2>&1"
echo [2/3] Menunggu URL Tunnel ^& Sinkronisasi ke HiveMQ...
venv\Scripts\python.exe sync_tunnel.py
echo [3/3] Menjalankan Server Flask Agri-Sense...
for /f "usebackq tokens=1,* delims==" %%a in (".env") do set "%%a=%%b"
venv\Scripts\python.exe app.py
pause