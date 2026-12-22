"""Rutas, fuentes y parámetros comunes del pipeline."""
from __future__ import annotations

import os
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]

# Dentro del contenedor las rutas llegan por variables de entorno
# (docker-compose.yml); fuera de él se usan carpetas del propio repo.
CRUDO = Path(os.environ.get("CON_CRUDO", RAIZ / "datos" / "crudo"))
LAGO = Path(os.environ.get("CON_LAGO", RAIZ / "datos" / "lago"))
WEB_DATOS = RAIZ / "web" / "datos"
SEMILLAS = RAIZ / "semillas"

NUCLEOS = int(os.environ.get("CON_NUCLEOS", "6"))
MEMORIA = os.environ.get("CON_MEMORIA", "6g")

# Primer año que se descarga. Hay datos desde 2012, pero con tres años
# completos ya hay volumen de sobra (unos 70 GB de XML sin comprimir).
DESDE = int(os.environ.get("CON_DESDE", "2024"))

BASE = "https://contrataciondelsectorpublico.gob.es/sindicacion"

# Los tres conjuntos de datos abiertos de la Plataforma de Contratación del
# Sector Público (Ministerio de Hacienda). Los años cerrados se publican en un
# ZIP anual; el año en curso, en un ZIP por mes cerrado.
FUENTES = {
    "perfiles": {
        "ruta": "sindicacion_643/licitacionesPerfilesContratanteCompleto3_{periodo}.zip",
        "descripcion": "Licitaciones publicadas en la Plataforma (Estado y entidades adheridas)",
    },
    "agregadas": {
        "ruta": "sindicacion_1044/PlataformasAgregadasSinMenores_{periodo}.zip",
        "descripcion": "Licitaciones de las plataformas autonómicas que agrega la Plataforma",
    },
    "menores": {
        "ruta": "sindicacion_1143/contratosMenoresPerfilesContratantes_{periodo}.zip",
        "descripcion": "Contratos menores publicados en los perfiles del contratante",
    },
}

# Umbrales del contrato menor (art. 118 de la Ley 9/2017), sin IVA.
UMBRAL_MENOR = {"obras": 40_000, "otros": 15_000}

# Tablas del lago.
BRONCE = LAGO / "bronce"
PLATA = LAGO / "plata"
ORO = LAGO / "oro"
CALIDAD = LAGO / "calidad"

# Códigos de resultado que son una adjudicación efectiva (adjudicado, formalizado…).
ADJUDICADO = ("1", "2", "8", "9", "10", "11")
# Procedimientos abiertos: cualquiera puede presentarse.
ABIERTOS = ("1", "9")
