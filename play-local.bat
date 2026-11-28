@echo off
rem Runs the Landmark server on this computer only, without the tunnel, and opens it in the browser.
rem Players on the same Wi-Fi can join at the address the server window prints.
rem   play-local.bat          port 8080
rem   play-local.bat 8091     another port, to test while the real server is running
rem Close the server window to stop.
cd /d "%~dp0"
set PORT=%1
if "%PORT%"=="" set PORT=8080
start "Landmark server %PORT%" python server.py %PORT%
timeout /t 1 /nobreak >nul
start "" http://localhost:%PORT%
