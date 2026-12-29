@echo off
setlocal
set "SCRIPT_DIR=%~dp0"
if not defined AGY_FLEET_CLI_NAME set "AGY_FLEET_CLI_NAME=%~n0"
py -3 -X utf8 -c "import sys; sys.exit(sys.version_info < (3, 9))" >nul 2>&1
if errorlevel 1 goto python3
py -3 -X utf8 "%SCRIPT_DIR%..\scripts\yf_win.py" %*
exit /b %errorlevel%
:python3
python3 -X utf8 -c "import sys; sys.exit(sys.version_info < (3, 9))" >nul 2>&1
if errorlevel 1 goto python
python3 -X utf8 "%SCRIPT_DIR%..\scripts\yf_win.py" %*
exit /b %errorlevel%
:python
python -X utf8 -c "import sys; sys.exit(sys.version_info < (3, 9))" >nul 2>&1
if errorlevel 1 goto missing
python -X utf8 "%SCRIPT_DIR%..\scripts\yf_win.py" %*
exit /b %errorlevel%
:missing
echo Python 3.9+ is required. Install Python for Windows. >&2
exit /b 2
