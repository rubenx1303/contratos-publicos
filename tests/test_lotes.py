"""Reparto del importe en lotes con varios ganadores. Necesita Spark: se ejecuta
en el contenedor (run.ps1 tests) y se salta en GitHub Actions."""
import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

COLUMNAS = ("id_entrada string, lote string, adj_nif string, adj_nombre_norm string, resultado string, "
            "fecha_formalizacion string, importe_resultado_sin_iva double, presupuesto_sin_iva double, "
            "importe_estimado double, lote_sin_identificar boolean")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


def fila(caso, nif, importe, presupuesto=None, estimado=None, resultado="9", formalizado="2025-01-01", sin_lote=False):
    return (caso, "1", nif, None, resultado, formalizado, importe, presupuesto, estimado, sin_lote)


def test_repartir_lotes(spark):
    from pyspark.sql import functions as F
    from contratos.plata import repartir_lotes
    casos = [
        # Acuerdo marco: tres ganadores con el importe completo -> se cuenta una vez.
        *[fila("marco", n, 100.0, 100.0) for n in "ABC"],
        # Reparto real: la suma cabe en el presupuesto -> no se toca.
        *[fila("reparto", n, i, 100.0) for n, i in (("A", 60.0), ("B", 38.0))],
        # Importes distintos que no caben -> el presupuesto, en proporción.
        *[fila("distintos", n, i, 100.0) for n, i in (("A", 90.0), ("B", 60.0))],
        # Sin presupuesto del lote: iguales, una vez; distintos, contra el estimado.
        *[fila("sin_pres", n, 50.0) for n in "AB"],
        *[fila("estimado", n, i, None, 100.0) for n, i in (("A", 80.0), ("B", 120.0))],
        # La misma adjudicación publicada como adjudicada y como formalizada.
        fila("doble", "A", 70.0, 100.0, resultado="8", formalizado=None), fila("doble", "A", 70.0, 100.0),
        # No se sabe a qué lote corresponde cada resultado -> no se toca.
        *[fila("sin_lote", "A", 40.0, sin_lote=True) for _ in range(2)],
        # Un solo ganador por encima del presupuesto -> no se toca.
        fila("uno", "A", 130.0, 100.0),
    ]
    df = (spark.createDataFrame(casos, COLUMNAS)
          .withColumn("resultado_adjudicado", F.lit(True))
          .withColumn("importe_sin_iva", F.col("importe_resultado_sin_iva")))
    r = {f.id_entrada: (round(f.suma, 2), f.n, f.g) for f in repartir_lotes(df).groupBy("id_entrada").agg(
        F.sum("importe_sin_iva").alias("suma"), F.count("*").alias("n"), F.max("ganadores_lote").alias("g")).collect()}
    assert r == {"marco": (100.0, 3, 3), "reparto": (98.0, 2, 2), "distintos": (100.0, 2, 2),
                 "sin_pres": (50.0, 2, 2), "estimado": (120.0, 2, 2), "doble": (70.0, 1, 1),
                 "sin_lote": (80.0, 2, 1), "uno": (130.0, 1, 1)}
