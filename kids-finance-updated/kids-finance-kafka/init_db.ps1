Set-Content -Path .\init_db.ps1 -Encoding UTF8 -Value @(
'param(',
'  [string]$ContainerName = "pg-kafka-demo",',
'  [string]$DB = "miapp",',
'  [string]$User = "miusuario"',
')',
'',
'docker exec -it $ContainerName psql -U $User -d $DB -c "CREATE TABLE IF NOT EXISTS saldos (cuenta_id UUID PRIMARY KEY, saldo INT NOT NULL DEFAULT 0, updated_at TIMESTAMP NOT NULL DEFAULT NOW());"',
'docker exec -it $ContainerName psql -U $User -d $DB -c "CREATE TABLE IF NOT EXISTS resumen_topics (id BIGSERIAL PRIMARY KEY, ts TIMESTAMP NOT NULL DEFAULT NOW(), tareas INT NOT NULL, canjes INT NOT NULL, emociones INT NOT NULL);"',
'Write-Host "Tablas listas ✅"'
)
