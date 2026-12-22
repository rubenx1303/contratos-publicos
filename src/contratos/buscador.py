"""Fichero de búsqueda de la web: contratos no menores a partir de un importe.

GitHub Pages solo sirve ficheros, sin base de datos detrás. La web descarga
este fichero la primera vez que se usa el buscador y busca en el navegador.
Para que pese poco va por columnas, con los nombres repetidos una sola vez
(diccionario) y comprimido con gzip.
"""
from __future__ import annotations

import gzip
import html
import json

from pyspark.sql import DataFrame, functions as F

from . import config, nif

MINIMO = 100_000       # euros sin IVA: por debajo el fichero pesaría demasiado
LARGO_OBJETO = 160
FICHA = "https://contrataciondelestado.es/wps/poc?uri=deeplink:detalle_licitacion&idEvl="


def _filas(h: DataFrame, lic: DataFrame, org: DataFrame, emp: DataFrame, ter: DataFrame) -> list:
    """Una fila por expediente y empresa: suma los lotes que ganó."""
    objeto = F.trim(F.regexp_replace("objeto", r"\s+", " "))
    return (h.where(~F.col("es_menor")).groupBy("id_entrada", "empresa_sk").agg(
                F.sum("importe_sin_iva").alias("importe"), F.max("fecha_adjudicacion_key").alias("fecha"),
                F.max("ofertas").alias("ofertas"), F.first("organismo_sk", ignorenulls=True).alias("organismo_sk"),
                F.first("nuts", ignorenulls=True).alias("nuts"))
            .where(F.col("importe") >= MINIMO)
            .join(org.select("organismo_sk", "organismo", "jerarquia"), "organismo_sk")
            .join(emp.select("empresa_sk", F.col("nombre").alias("empresa")), "empresa_sk", "left")
            .join(ter.select("nuts", "provincia"), "nuts", "left")
            .join(lic.select("id_entrada", "enlace", F.substring(objeto, 1, LARGO_OBJETO).alias("objeto")), "id_entrada")
            .orderBy(F.desc("importe"), "id_entrada")
            .select("objeto", "organismo", "jerarquia", "empresa", "provincia", "fecha", "importe", "ofertas", "enlace").collect())


def _indice(valores: list) -> tuple[list, list]:
    """Diccionario de valores distintos y la posición de cada uno."""
    distintos: dict = {}
    posiciones = [distintos.setdefault(v or "", len(distintos)) for v in valores]
    return list(distintos), posiciones


def _guardar(nombre: str, datos) -> None:
    crudo = json.dumps(datos, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    # mtime=0: si los datos no cambian, el fichero tampoco.
    comprimido = gzip.compress(crudo, 9, mtime=0)
    (config.WEB_DATOS / f"{nombre}.json.gz").write_bytes(comprimido)
    print(f"  web/datos/{nombre}.json.gz  {len(comprimido) / 1e6:,.1f} MB")


def exportar(h: DataFrame, lic: DataFrame, org: DataFrame, emp: DataFrame, ter: DataFrame) -> int:
    filas = _filas(h, lic, org, emp, ter)
    datos = {"minimo": MINIMO, "ficha": FICHA, "n": len(filas)}
    for campo in ("organismo", "empresa", "provincia"):
        datos[f"{campo}s"], datos[campo] = _indice([f[campo] for f in filas])
    # De quién depende cada órgano, para que "Ministerio de Defensa" encuentre
    # también lo que compran sus direcciones generales.
    depende = {f.organismo or "": f.jerarquia or "" for f in filas}
    datos["depende"] = [depende[o].removeprefix("Sector Público > ") for o in datos["organismos"]]
    datos["objeto"] = [nif.sin_dni(html.unescape(f.objeto or "").replace("\xa0", " ")) for f in filas]
    datos["fecha"] = [f.fecha for f in filas]
    datos["importe"] = [round(f.importe) for f in filas]
    datos["ofertas"] = [f.ofertas or 0 for f in filas]
    _guardar("buscador", datos)
    # Los enlaces apenas se comprimen y pesan más que todo lo demás: van
    # aparte y la web los baja después, sin hacer esperar a la respuesta.
    _guardar("enlaces", [(f.enlace or "").removeprefix(FICHA) for f in filas])
    return len(filas)
