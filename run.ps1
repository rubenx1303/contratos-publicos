# Atajos para Windows. Todo se ejecuta dentro del contenedor de Docker.
#
#   .\run.ps1 descargar      baja los ZIP nuevos de la Plataforma de Contratación
#   .\run.ps1 todo           bronce, plata, oro, calidad y exportar
#   .\run.ps1 bronce | plata | oro | calidad | exportar
#   .\run.ps1 tests          pruebas unitarias
#   .\run.ps1 sql "select …" consulta rápida sobre las tablas del lago
#   .\run.ps1 web            sirve la web en http://localhost:8503
#   .\run.ps1 construir      vuelve a construir la imagen de Docker
param(
    [Parameter(Position = 0)][string]$Paso = "todo",
    [Parameter(Position = 1, ValueFromRemainingArguments = $true)][string[]]$Resto
)
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path .env)) {
    Write-Host "Falta .env: copia .env.ejemplo a .env y pon la carpeta de los ZIP." -ForegroundColor Yellow
    exit 1
}

switch ($Paso) {
    "web" {
        Write-Host "Web en http://localhost:8503 (Ctrl+C para parar)"
        python -m http.server 8503 --directory web
    }
    "construir" { docker compose build }
    default { docker compose run --rm spark $Paso @Resto }
}
