"""Listas de códigos oficiales de CODICE -> CSV en semillas/.

Son las mismas listas a las que apunta el atributo listURI de cada código en
el XML, publicadas por la Dirección General del Patrimonio del Estado. Se
guardan en el repositorio porque cambian muy poco y así el pipeline no
depende de ellas al ejecutarse.
"""
from __future__ import annotations

import csv
import urllib.request
import xml.etree.ElementTree as ET

from . import config
from .descarga import AGENTE

BASE = "https://contrataciondelestado.es/codice/cl"
LISTAS = {
    "tipo_contrato": "2.08/ContractCode-2.08",
    "procedimiento": "2.07/SyndicationTenderingProcessCode-2.07",
    "estado": "2.04/SyndicationContractFolderStatusCode-2.04",
    "resultado": "2.09/TenderResultCode-2.09",
    "tipo_organismo": "2.10/ContractingAuthorityCode-2.10",
    "nuts": "2.08/NUTS-2021",
    "cpv": "2.04/CPV2008-2.04",
}


def generar() -> None:
    config.SEMILLAS.mkdir(exist_ok=True)
    for nombre, ruta in LISTAS.items():
        peticion = urllib.request.Request(f"{BASE}/{ruta}.gc", headers={"User-Agent": AGENTE})
        with urllib.request.urlopen(peticion, timeout=120) as r:
            raiz = ET.fromstring(r.read())
        filas = []
        for fila in raiz.iter("Row"):
            v = {x.get("ColumnRef"): (x.findtext("SimpleValue") or "").strip() for x in fila.findall("Value")}
            filas.append({"codigo": v["code"], "nombre": v.get("nombre") or v.get("name", "")})
        if nombre == "nuts":  # solo España
            filas = [f for f in filas if f["codigo"].startswith("ES")]
        with open(config.SEMILLAS / f"{nombre}.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, ["codigo", "nombre"])
            w.writeheader()
            w.writerows(filas)
        print(f"  {nombre}: {len(filas)} códigos")
