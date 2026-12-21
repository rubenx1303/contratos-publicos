"""Sesión de Spark local con Delta Lake."""
from __future__ import annotations

from pyspark.sql import SparkSession

from . import config


def sesion() -> SparkSession:
    s = (
        SparkSession.builder.appName("contratos")
        .master(f"local[{config.NUCLEOS}]")
        .config("spark.driver.memory", config.MEMORIA)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", str(config.NUCLEOS * 4))
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.sql.parquet.compression.codec", "zstd")
        # Bronce guarda XML de hasta 1 MB por fila: lotes de lectura pequeños
        # para no pedir cientos de MB contiguos de memoria.
        .config("spark.sql.parquet.columnarReaderBatchSize", "256")
        .config("spark.sql.files.maxPartitionBytes", str(64 << 20))
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    return s


def ruta(capa, tabla: str) -> str:
    return str(capa / tabla)


def existe(capa, tabla: str) -> bool:
    """Tabla Delta con al menos un commit (una escritura fallida deja el log vacío)."""
    return any((capa / tabla / "_delta_log").glob("*.json"))
