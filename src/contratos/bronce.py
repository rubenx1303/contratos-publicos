"""Bronce: cada <entry> de los ATOM, tal cual, en una tabla Delta.

Un ZIP anual trae cientos de ficheros ATOM y unos 20 GB de XML. Spark no lee
ZIP, así que los ficheros se descomprimen por tandas en el disco temporal del
contenedor, se cargan y se borran. La carga es idempotente: cada tanda
sustituye (replaceWhere) las filas de esos mismos ficheros, y los ficheros ya
cargados con el mismo ETag se saltan. Si se corta a medias, basta repetir.

Tablas:
  bronce/entradas  una fila por <entry>: xml en bruto + id y fecha de la versión
  bronce/borrados  las marcas <at:deleted-entry> (expedientes retirados)
  bronce/ficheros  control de carga: cada fichero ATOM cargado, con su ETag
"""
from __future__ import annotations

import json
import shutil
import tempfile
import time
import zipfile
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from . import config
from .spark import existe, ruta

TANDA_BYTES = 1_500_000_000  # XML sin comprimir por tanda


def _manifiesto() -> dict:
    m = config.CRUDO / "manifiesto.json"
    return json.loads(m.read_text("utf-8")) if m.exists() else {}


def _ya_cargados(spark: SparkSession, fuente: str, periodo: str) -> dict[str, str]:
    """{fichero: etag} de lo que ya está en bronce para ese ZIP, según la tabla
    de control (incluye los ficheros que no traían ninguna entrada)."""
    filas = []
    for tabla in ("ficheros", "entradas"):
        if existe(config.BRONCE, tabla):
            filas += (spark.read.format("delta").load(ruta(config.BRONCE, tabla))
                      .where((F.col("fuente") == fuente) & (F.col("periodo") == periodo))
                      .select("fichero", "etag").distinct().collect())
    return {f.fichero: f.etag for f in filas}


def _tandas(miembros: list[zipfile.ZipInfo]) -> list[list[zipfile.ZipInfo]]:
    tandas, actual, tam = [], [], 0
    for m in miembros:
        if actual and tam + m.file_size > TANDA_BYTES:
            tandas.append(actual)
            actual, tam = [], 0
        actual.append(m)
        tam += m.file_size
    return tandas + ([actual] if actual else [])


def _entradas(texto: DataFrame) -> DataFrame:
    trozos = texto.select("fichero", F.col("value").alias("x"))
    # Cada trozo acaba justo antes de un </entry>; lo que va tras el último
    # "<entry" es la entrada completa.
    xml = F.concat(F.lit("<entry"), F.substring_index("x", "<entry", -1), F.lit("</entry>"))
    return (trozos.where(F.col("x").contains("<entry"))
            .select("fichero", xml.alias("xml"))
            .select(
                "fichero",
                F.nullif(F.regexp_extract("xml", r"<id>([^<]+)</id>", 1), F.lit("")).alias("id_entrada"),
                F.nullif(F.regexp_extract("xml", r"<updated>([^<]+)</updated>", 1), F.lit("")).alias("actualizado"),
                "xml",
            ))


def _borrados(texto: DataFrame) -> DataFrame:
    marcas = texto.select("fichero", F.explode(
        F.regexp_extract_all("value", F.lit(r"(<at:deleted-entry\s[^>]*>)"), 1)).alias("m"))
    return marcas.select(
        "fichero",
        F.regexp_extract("m", r'ref="([^"]+)"', 1).alias("id_entrada"),
        F.regexp_extract("m", r'when="([^"]+)"', 1).alias("borrado"),
    )


def _escribir(df: DataFrame, tabla: str, condicion: str) -> None:
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", condicion)
       .partitionBy("fuente", "periodo")
       .save(ruta(config.BRONCE, tabla)))


def _cargar_zip(spark: SparkSession, fuente: str, zip_ruta: Path, etag: str | None) -> int:
    periodo = zip_ruta.stem
    previos = _ya_cargados(spark, fuente, periodo)
    if previos and any(e != etag for e in previos.values()):
        print(f"  {fuente}/{periodo}: el ZIP ha cambiado, se recarga entero")
        previos = {}
    with zipfile.ZipFile(zip_ruta) as z:
        miembros = [m for m in z.infolist() if m.filename.endswith(".atom") and m.filename not in previos]
        if not miembros:
            print(f"  {fuente}/{periodo}: al día")
            return 0
        total = 0
        for i, tanda in enumerate(_tandas(miembros), 1):
            t = time.time()
            with tempfile.TemporaryDirectory(prefix="bronce-") as tmp:
                for m in tanda:
                    destino = Path(tmp) / Path(m.filename).name
                    with z.open(m) as origen, open(destino, "wb") as f:
                        shutil.copyfileobj(origen, f, 1 << 20)
                # Cada "línea" acaba en </entry>: Spark reparte los ficheros
                # grandes entre núcleos sin cargar cada uno entero en memoria.
                texto = (spark.read.text(tmp, lineSep="</entry>")
                         .withColumn("fichero", F.col("_metadata.file_name")))
                comunes = [F.lit(fuente).alias("fuente"), F.lit(periodo).alias("periodo"),
                           F.lit(etag).alias("etag"), F.current_timestamp().alias("cargado")]
                lista = ",".join("'" + Path(m.filename).name.replace("'", "") + "'" for m in tanda)
                condicion = f"fuente = '{fuente}' AND periodo = '{periodo}' AND fichero IN ({lista})"
                entradas = _entradas(texto).select(*comunes, "*")
                _escribir(entradas, "entradas", condicion)
                _escribir(_borrados(texto).select(*comunes, "*"), "borrados", condicion)
            n = (spark.read.format("delta").load(ruta(config.BRONCE, "entradas"))
                 .where(condicion).count())
            # Tabla de control: un fichero cargado, aunque no tuviera entradas.
            control = spark.createDataFrame(
                [(Path(m.filename).name, m.file_size) for m in tanda], "fichero string, bytes long")
            _escribir(control.select(*comunes, "*"), "ficheros", condicion)
            total += n
            mb = sum(m.file_size for m in tanda) / 1e6
            print(f"  {fuente}/{periodo} tanda {i}: {len(tanda)} ficheros, {mb:,.0f} MB de XML, "
                  f"{n:,} entradas en {time.time() - t:,.0f} s")
        return total


def ejecutar(spark: SparkSession, fuentes: list[str] | None = None) -> None:
    manifiesto = _manifiesto()
    for fuente in fuentes or list(config.FUENTES):
        carpeta = config.CRUDO / fuente
        for zip_ruta in sorted(carpeta.glob("*.zip")):
            clave = f"{fuente}/{zip_ruta.stem}"
            if clave not in manifiesto:
                print(f"  {clave}: sin entrada en el manifiesto (descarga a medias), se salta")
                continue
            _cargar_zip(spark, fuente, zip_ruta, manifiesto[clave].get("etag"))
