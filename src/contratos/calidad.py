"""Comprobaciones de calidad de datos.

Cada comprobación devuelve un número (filas que fallan o un porcentaje) y se
compara con su umbral. Las de nivel "error" paran el pipeline antes de
exportar nada a la web; las de nivel "aviso" solo se apuntan. El resultado de
cada ejecución se añade a la tabla Delta calidad/resultados, así se puede ver
cómo evoluciona.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import SparkSession, Window, functions as F

from . import config, nif
from .exportar import analizables, con_importe
from .oro import MAXIMO_MENOR
from .spark import ruta


@dataclass
class Comprobacion:
    nombre: str
    tabla: str
    nivel: str          # "error" o "aviso"
    descripcion: str
    valor: float
    umbral: float       # falla si valor > umbral

    @property
    def ok(self) -> bool:
        return self.valor <= self.umbral


def _t(spark: SparkSession, capa, tabla: str):
    return spark.read.format("delta").load(ruta(capa, tabla))


def comprobaciones(spark: SparkSession) -> list[Comprobacion]:
    br = _t(spark, config.BRONCE, "entradas")
    ver = _t(spark, config.PLATA, "versiones")
    exp = _t(spark, config.PLATA, "expedientes")
    adj = _t(spark, config.PLATA, "adjudicaciones")
    fall = _t(spark, config.PLATA, "lecturas_fallidas")
    h = _t(spark, config.ORO, "hechos_adjudicacion")
    org = _t(spark, config.ORO, "dim_organismo")
    emp = _t(spark, config.ORO, "dim_empresa")
    cpv = _t(spark, config.ORO, "dim_cpv")
    ter = _t(spark, config.ORO, "dim_territorio")

    n_br = br.count()
    n_h = h.count()
    c = []

    def nueva(nombre, tabla, nivel, descripcion, valor, umbral=0):
        c.append(Comprobacion(nombre, tabla, nivel, descripcion, float(valor), float(umbral)))

    nueva("entradas_sin_id", "bronce/entradas", "error",
          "Entradas sin <id> o sin <updated>",
          br.where(F.col("id_entrada").isNull() | F.col("actualizado").isNull()).count())
    nueva("lecturas_fallidas_pct", "plata/lecturas_fallidas", "error",
          "Porcentaje de entradas cuyo XML no se pudo leer", 100 * fall.count() / max(n_br, 1), 0.5)
    nueva("versiones_unicas", "plata/versiones", "error",
          "Versiones repetidas (mismo id y misma fecha)",
          ver.groupBy("id_entrada", "actualizado").count().where("count > 1").count())
    nueva("expedientes_unicos", "plata/expedientes", "error",
          "Expedientes repetidos",
          exp.groupBy("id_entrada").count().where("count > 1").count())
    nueva("expedientes_sin_organo", "plata/expedientes", "error",
          "Expedientes sin órgano de contratación", exp.where(F.col("org_clave").isNull()).count())
    nueva("importes_negativos", "plata/adjudicaciones", "error",
          "Adjudicaciones con importe negativo", adj.where(F.col("importe_sin_iva") < 0).count())
    hoy = datetime.now().date()
    nueva("fechas_imposibles", "plata/adjudicaciones", "aviso",
          "Adjudicaciones fechadas antes de 2000 o más de un año en el futuro",
          adj.where((F.col("fecha_adjudicacion") < F.lit("2000-01-01").cast("date")) |
                    (F.col("fecha_adjudicacion") > F.date_add(F.lit(hoy), 365))).count())
    con_adj = adj.where(F.col("adj_nombre").isNotNull() | F.col("adj_id").isNotNull())
    nueva("nif_invalido_pct", "plata/adjudicaciones", "aviso",
          "Porcentaje de adjudicatarios sin NIF válido",
          100 * con_adj.where(~F.col("adj_tipo_nif").isin("empresa", "persona", "extranjero")).count()
          / max(con_adj.count(), 1), 10)
    nueva("hechos_sin_organismo", "oro/hechos_adjudicacion", "error",
          "Adjudicaciones sin organismo en la dimensión", h.where(F.col("organismo_sk").isNull()).count())
    sin_empresa = (h.where(F.col("empresa_sk").isNotNull())
                   .join(emp, "empresa_sk", "left_anti").count())
    nueva("integridad_empresa", "oro/hechos_adjudicacion", "error",
          "Adjudicaciones cuya empresa no está en dim_empresa", sin_empresa)
    actuales = org.groupBy("org_id").agg(F.sum(F.col("actual").cast("int")).alias("a")).where("a <> 1").count()
    nueva("scd2_una_actual", "oro/dim_organismo", "error",
          "Organismos sin exactamente una versión vigente", actuales)
    w = Window.partitionBy("org_id").orderBy("valido_desde")
    solapes = (org.withColumn("siguiente", F.lead("valido_desde").over(w))
               .where(F.col("siguiente").isNotNull() & (F.col("valido_hasta") != F.col("siguiente"))).count())
    nueva("scd2_sin_huecos", "oro/dim_organismo", "error",
          "Versiones de organismo con huecos o solapes entre fechas", solapes)
    nueva("importes_sospechosos", "oro/hechos_adjudicacion", "aviso",
          "Importes adjudicados absurdos (marcados y fuera de las sumas)",
          h.where("importe_sospechoso").count(), 1_000_000)
    nueva("cpv_desconocido_pct", "oro/hechos_adjudicacion", "aviso",
          "Porcentaje de adjudicaciones con CPV que no está en la lista oficial",
          100 * h.where(F.col("cpv").isNotNull()).join(cpv, "cpv", "left_anti").count() / max(n_h, 1), 2)
    nueva("nuts_desconocido_pct", "oro/hechos_adjudicacion", "aviso",
          "Porcentaje de adjudicaciones con provincia NUTS desconocida",
          100 * h.where(F.length("nuts") == 5).join(ter, "nuts", "left_anti").count() / max(n_h, 1), 2)
    # Que ninguna fuente se pierda por el camino: una fuente entera puede
    # desaparecer de los indicadores sin que falle nada más.
    efectivas = con_importe(h).groupBy("fuente").agg(
        F.count("*").alias("n"), F.sum(F.col("fecha_adjudicacion_key").isNull().cast("int")).alias("sin_fecha"))
    sin_fecha = {f.fuente: 100 * f.sin_fecha / f.n for f in efectivas.collect()}
    fecha = _t(spark, config.ORO, "dim_fecha")
    llegan = {f.fuente for f in analizables(h, fecha).select("fuente").distinct().collect()}
    cargadas = {f.fuente for f in br.select("fuente").distinct().collect()}
    nueva("fuentes_perdidas", "oro/hechos_adjudicacion", "error",
          "Fuentes cargadas que no llegan a los indicadores", len(cargadas - llegan))
    nueva("sin_fecha_pct", "oro/hechos_adjudicacion", "error",
          "Porcentaje de adjudicaciones sin ninguna fecha en la peor fuente",
          max(sin_fecha.values(), default=100), 15)
    lotes = (con_importe(h).where((F.col("ganadores_lote") > 1) & (F.col("presupuesto_sin_iva") > 0))
             .groupBy("id_entrada", "lote").agg(F.sum("importe_sin_iva").alias("suma"), F.max("importe_sin_iva").alias("mayor"),
                                                F.count("*").alias("n"), F.max("presupuesto_sin_iva").alias("pres"),
                                                F.max("importe_repartido").alias("repartido")))
    nueva("importe_repetido_lote", "oro/hechos_adjudicacion", "error",
          "Lotes con varios ganadores que suman más que su presupuesto sin haberse repartido",
          lotes.where((F.col("suma") > F.col("pres") * 1.051) & ~F.col("repartido")).count())
    # El ganador tiene que ser quien dice el anuncio.
    m = _t(spark, config.PLATA, "empresa_por_adjudicacion")
    nombres = m.select("adj_nombre", "clave", "metodo").groupBy("adj_nombre", "clave").agg(F.count("*").alias("n"))
    es_ute = F.udf(lambda n: nif.es_ute(None, n), "boolean")
    nueva("ute_a_nombre_de_un_socio", "plata/empresa_por_adjudicacion", "error",
          "Adjudicaciones de una UTE asignadas a una sola de sus empresas",
          nombres.where(~F.col("clave").startswith("U") & ~F.col("clave").startswith("NOMBRE:") & es_ute("adj_nombre"))
          .agg(F.coalesce(F.sum("n"), F.lit(0))).first()[0])
    relleno = F.udf(nif.es_relleno, "boolean")
    nueva("nif_de_relleno", "oro/dim_empresa", "error",
          "Empresas identificadas con un NIF de relleno, como A00000000",
          emp.where(F.col("nif").isNotNull() & relleno("nif")).count())
    nueva("ganadores_corregidos", "plata/empresa_por_adjudicacion", "aviso",
          "Adjudicaciones con el NIF de otra empresa, asignadas a la que nombra el anuncio",
          m.where(F.col("metodo").isin("conjunta", "nif_ajeno")).count(), 1_000_000)
    nueva("menores_imposibles", "oro/hechos_adjudicacion", "aviso",
          "Obras de emergencia publicadas como contratos menores",
          h.where(F.col("es_menor") & ~F.col("importe_sospechoso") & (F.col("importe_sin_iva") > MAXIMO_MENOR)).count(), 1_000_000)
    nueva("marcos_con_derivados", "oro/hechos_adjudicacion", "aviso",
          "Adjudicaciones de acuerdos marco cuyo dinero se cuenta en sus contratos derivados",
          h.where("marco_con_derivados").count(), 1_000_000)
    nueva("contratos_repetidos", "oro/hechos_adjudicacion", "aviso",
          "Adjudicaciones publicadas dos veces (se cuentan una)",
          h.where("repetida").count(), 1_000_000)
    nueva("rebajas_imposibles", "oro/hechos_adjudicacion", "error",
          "Rebajas sobre el presupuesto fuera de lo posible (menos del -1 % o más del 90 %)",
          h.where(~F.col("baja").between(-0.0101, 0.9001)).count(), 0)
    nueva("erratas_demostrables", "oro/hechos_adjudicacion", "aviso",
          "Erratas del anuncio: IVA incluido en la casilla sin IVA, importe por cien o NIF del propio órgano",
          h.where(F.col("errata").isNotNull()).count(), 1_000_000)
    nueva("ofertas_pyme_incoherentes", "oro/hechos_adjudicacion", "aviso",
          "Adjudicaciones con más ofertas de pymes que ofertas en total",
          h.where(F.col("ofertas_pyme") > F.col("ofertas")).count(), 1_000_000)
    return c


def ejecutar(spark: SparkSession) -> None:
    resultado = comprobaciones(spark)
    ejecucion = str(uuid.uuid4())[:8]
    ahora = datetime.now()
    filas = [(ejecucion, ahora, r.nombre, r.tabla, r.nivel, r.descripcion, r.valor, r.umbral, r.ok)
             for r in resultado]
    (spark.createDataFrame(filas, "ejecucion string, ejecutado timestamp, comprobacion string, tabla string, "
                                  "nivel string, descripcion string, valor double, umbral double, ok boolean")
     .write.format("delta").mode("append").save(ruta(config.CALIDAD, "resultados")))
    for r in resultado:
        marca = "ok   " if r.ok else ("FALLO" if r.nivel == "error" else "aviso")
        print(f"  {marca} {r.nombre:<28} {r.valor:>14,.2f}  (umbral {r.umbral:,.2f})")
    errores = [r.nombre for r in resultado if not r.ok and r.nivel == "error"]
    if errores:
        raise SystemExit(f"Calidad: fallan {', '.join(errores)}. No se exporta nada.")
