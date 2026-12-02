@echo off
set "BCN_AGENT_ID={{.AgentID}}"
set "BCN_AGENT_MODE={{.Mode}}"
powershell.exe -NoProfile -NonInteractive -InputFormat None -ExecutionPolicy Bypass -File "%~dp0bcc.ps1" %*
exit /b %ERRORLEVEL%
