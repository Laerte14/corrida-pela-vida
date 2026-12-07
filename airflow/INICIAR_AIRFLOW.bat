@echo off
cd /d %~dp0
docker compose up -d
echo Aguardando o Airflow iniciar (2 minutos)...
timeout /t 120
start http://localhost:8080
