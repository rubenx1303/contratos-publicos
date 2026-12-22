"""Indicadores pequeños en JSON para la web estática (web/datos/).

La web no consulta el lago: lee estos ficheros, que pesan unos cientos de KB,
y se puede publicar gratis en GitHub Pages. Los importes van sin IVA y sin los
marcados como sospechosos. Las personas físicas no aparecen con nombre.
"""
from __future__ import annotations

import json
import re
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from . import buscador, config, nif
from .spark import ruta

MIN_ADJ_ORGANISMO = 30   # adjudicaciones mínimas para medir la concentración de un órgano
MIN_IMPORTE_ORGANISMO = 1_000_000  # y euros adjudicados: con importes ínfimos el índice no dice nada
TRAMO_MENOR = 500        # euros por barra en el histograma del contrato menor


def _t(spark, capa, tabla) -> DataFrame:
    return spark.read.format("delta").load(ruta(capa, tabla))


def _filas(df: DataFrame) -> list[dict]:
    def limpio(v):
        if isinstance(v, float):
            return round(v, 4)
        if isinstance(v, str) and not v.startswith("http"):
            return nif.sin_dni(v)
        if hasattr(v, "isoformat"):
            return v.isoformat()
        return v
    return [{k: limpio(v) for k, v in r.asDict().items()} for r in df.collect()]


def _guardar(nombre: str, datos) -> None:
    config.WEB_DATOS.mkdir(parents=True, exist_ok=True)
    texto = json.dumps(datos, ensure_ascii=False, separators=(",", ":"))
    (config.WEB_DATOS / f"{nombre}.json").write_text(texto, "utf-8")
    print(f"  web/datos/{nombre}.json  {len(texto) / 1024:,.0f} KB")


def nombre_claro():
    """Cientos de órganos se llaman igual ("Pleno", "Alcaldía", "Consejería de
    Sanidad"): si el nombre se repite, se añade de quién depende."""
    niveles = F.filter(F.split(F.coalesce("jerarquia", F.lit("")), " > "),
                       lambda n: (n != "") & ~n.isin("Sector Público", "Ayuntamientos") & ~F.contains(F.lower("nombre"), F.lower(n)))
    repetido = F.count("*").over(Window.partitionBy(F.lower("nombre"))) > 2
    concreto = F.lower("nombre").rlike("ayuntamiento|ajuntament|concello|diputaci")
    return F.when(repetido & ~concreto & (F.size(niveles) > 0),
                  F.concat("nombre", F.lit(" ("), F.element_at(niveles, -1), F.lit(")"))).otherwise(F.col("nombre"))


def con_importe(h: DataFrame) -> DataFrame:
    """Adjudicaciones efectivas (adjudicado o formalizado) con importe creíble."""
    return h.where(F.col("resultado").isin(*config.ADJUDICADO) & ~F.col("importe_sospechoso") & ~F.col("repetida")
                   & F.col("importe_sin_iva").isNotNull())


def analizables(h: DataFrame, fecha: DataFrame) -> DataFrame:
    """Lo que entra en los indicadores. Los ficheros de un año también traen
    expedientes antiguos que se actualizaron ese año: se analiza lo adjudicado
    desde config.DESDE hasta el último mes descargado (el siguiente solo
    traería los primeros días)."""
    manifiesto = json.loads((config.CRUDO / "manifiesto.json").read_text("utf-8"))
    ultimo = max(re.findall(r"20\d{4}(?!\d)", " ".join(manifiesto)), default=datetime.now().strftime("%Y%m"))
    hasta = min(int(ultimo) * 100 + 31, int(datetime.now().strftime("%Y%m%d")))
    return (con_importe(h)
            # El marco cuenta como adjudicación, pero su dinero ya está en los
            # contratos derivados.
            .withColumn("importe_sin_iva", F.when(F.col("marco_con_derivados"), 0.0).otherwise(F.col("importe_sin_iva")))
            .join(fecha.select(F.col("fecha_key").alias("fecha_adjudicacion_key"), "año", "año_mes"),
                  "fecha_adjudicacion_key")
            .where((F.col("año") >= config.DESDE) & (F.col("fecha_adjudicacion_key") <= hasta)))


def ejecutar(spark: SparkSession) -> None:
    h = _t(spark, config.ORO, "hechos_adjudicacion")
    emp = _t(spark, config.ORO, "dim_empresa")
    org = _t(spark, config.ORO, "dim_organismo")
    fecha = _t(spark, config.ORO, "dim_fecha")
    ter = _t(spark, config.ORO, "dim_territorio")
    cpv = _t(spark, config.ORO, "dim_cpv").select("division", "nombre_division").distinct()
    tipo = _t(spark, config.ORO, "dim_tipo_contrato").withColumnRenamed("codigo", "tipo_contrato").withColumnRenamed("nombre", "tipo")
    proc = _t(spark, config.ORO, "dim_procedimiento").withColumnRenamed("codigo", "procedimiento").withColumnRenamed("nombre", "nombre_procedimiento")
    lic = _t(spark, config.ORO, "hechos_licitacion")

    h = analizables(h, fecha).persist()
    concurridas = h.where(~F.col("es_menor"))
    org_actual = org.where("actual").select("org_id", "organismo_sk", nombre_claro().alias("organismo"), "jerarquia")
    org_sk = org.select("organismo_sk", "org_id")
    h_org = h.join(org_sk, "organismo_sk").join(org_actual.drop("organismo_sk"), "org_id")

    # Resumen
    r = h.agg(
        F.count("*").alias("adjudicaciones"),
        F.sum("importe_sin_iva").alias("importe"),
        F.countDistinct("empresa_sk").alias("empresas"),
        F.min("año_mes").alias("desde"), F.max("año_mes").alias("hasta"),
        F.sum(F.col("es_menor").cast("int")).alias("menores"),
        F.sum(F.when(F.col("es_menor"), F.col("importe_sin_iva"))).alias("importe_menores"),
    ).first().asDict()
    r |= concurridas.agg(
        F.avg((F.col("ofertas") == 1).cast("double")).alias("una_oferta"),
        F.avg(F.when(F.col("procedimiento").isin(*config.ABIERTOS), (F.col("ofertas") == 1).cast("double")))
         .alias("una_oferta_abiertos"),
        F.avg("ofertas").alias("ofertas_media"),
        F.avg("baja").alias("baja_media")).first().asDict()
    r["organismos"] = h_org.select("org_id").distinct().count()
    r["licitaciones"] = lic.count()
    r["desiertas"] = lic.where("desierta").count()
    r["generado"] = datetime.now().isoformat(timespec="minutes")
    _guardar("resumen", r)

    # Evolución mensual
    _guardar("mensual", _filas(
        h.where(F.col("año_mes").isNotNull()).groupBy("año_mes").agg(
            F.count("*").alias("adjudicaciones"),
            F.round(F.sum("importe_sin_iva")).alias("importe"),
            F.sum(F.col("es_menor").cast("int")).alias("menores"),
            F.avg(F.when(~F.col("es_menor"), (F.col("ofertas") == 1).cast("double"))).alias("una_oferta"),
        ).orderBy("año_mes")))

    # Empresas que más dinero público reciben
    por_empresa = h.groupBy("empresa_sk").agg(
        F.round(F.sum("importe_sin_iva")).alias("importe"),
        F.count("*").alias("adjudicaciones"),
        F.countDistinct("organismo_sk").alias("organismos"),
        F.avg(F.when(~F.col("es_menor"), (F.col("ofertas") == 1).cast("double"))).alias("una_oferta"),
        F.avg(F.col("es_menor").cast("double")).alias("menores"))
    total = r["importe"] or 1
    top = (por_empresa.join(emp, "empresa_sk").where(F.col("tipo") != "persona")
           .withColumn("cuota", F.col("importe") / total)
           .join(ter.select("nuts", "provincia"), "nuts", "left")
           .orderBy(F.desc("importe")).limit(100)
           .select("nombre", "nif", "forma_juridica", "es_ute", "variantes_nombre", "provincia",
                   "importe", "cuota", "adjudicaciones", "organismos", "una_oferta", "menores"))
    _guardar("empresas", _filas(top))

    # Los contratos más grandes, con el órgano que los adjudicó y su ficha oficial
    mayores = (concurridas.orderBy(F.desc("importe_sin_iva")).limit(60)
               .join(org_sk, "organismo_sk").join(org_actual.drop("organismo_sk"), "org_id")
               .join(emp.select("empresa_sk", F.col("nombre").alias("empresa")), "empresa_sk", "left")
               .join(lic.select("id_entrada", "enlace", "objeto"), "id_entrada")
               .join(proc, "procedimiento", "left")
               .orderBy(F.desc("importe_sin_iva"))
               .select("organismo", "jerarquia", "empresa", F.substring("objeto", 1, 220).alias("objeto"),
                       F.col("fecha_adjudicacion_key").alias("fecha"), F.round("importe_sin_iva").alias("importe"),
                       "ofertas", F.col("nombre_procedimiento").alias("procedimiento"), "enlace"))
    _guardar("mayores", _filas(mayores))

    # Contratos para la consulta de la web
    buscador.exportar(h, lic, org_sk.join(org_actual.drop("organismo_sk"), "org_id"), emp, ter)

    # Concentración: cuánto se lleva el primer proveedor de cada órgano
    po = h_org.groupBy("org_id", "empresa_sk").agg(F.sum("importe_sin_iva").alias("imp"), F.count("*").alias("n"))
    w = Window.partitionBy("org_id")
    po = (po.withColumn("total", F.sum("imp").over(w)).withColumn("n_total", F.sum("n").over(w))
          .withColumn("cuota", F.try_divide("imp", "total"))
          .withColumn("rango", F.row_number().over(w.orderBy(F.desc("imp")))))
    conc = (po.groupBy("org_id").agg(
                F.first("total").alias("importe"), F.first("n_total").alias("adjudicaciones"),
                F.count("*").alias("proveedores"),
                F.round(F.sum(F.pow(F.col("cuota") * 100, 2))).alias("hhi"),
                F.max(F.when(F.col("rango") == 1, F.col("cuota"))).alias("cuota_primero"),
                F.max(F.when(F.col("rango") == 1, F.col("empresa_sk"))).alias("empresa_sk"))
            .where((F.col("adjudicaciones") >= MIN_ADJ_ORGANISMO) & (F.col("importe") >= MIN_IMPORTE_ORGANISMO))
            .join(org_actual.select("org_id", "organismo", "jerarquia"), "org_id")
            .join(emp.select("empresa_sk", F.col("nombre").alias("primer_proveedor")), "empresa_sk", "left")
            .drop("empresa_sk", "org_id"))
    conc = conc.persist()
    _guardar("concentracion", {
        "minimo_adjudicaciones": MIN_ADJ_ORGANISMO,
        "minimo_importe": MIN_IMPORTE_ORGANISMO,
        "total": conc.count(),
        "muy_concentrados": conc.where("hhi > 2500").count(),
        "mitad_a_uno": conc.where("cuota_primero >= 0.5").count(),
        "organismos": _filas(conc.orderBy(F.desc("hhi"), F.desc("importe")).limit(150)),
        "distribucion": _filas(conc.groupBy(F.least(F.floor(F.col("hhi") / 1000), F.lit(9)).alias("tramo"))
                               .count().orderBy("tramo")),
    })

    # Competencia: ofertas recibidas y rebaja conseguida
    tramo = (F.when(F.col("ofertas") >= 11, F.lit("11+"))
             .when(F.col("ofertas") >= 6, F.lit("6-10"))
             .otherwise(F.col("ofertas").cast("string")))
    _guardar("competencia", {
        "por_ofertas": _filas(concurridas.where(F.col("ofertas") >= 1).groupBy(tramo.alias("ofertas")).agg(
            F.count("*").alias("adjudicaciones"), F.count("baja").alias("con_baja"), F.avg("baja").alias("baja_media"),
            F.percentile_approx("baja", 0.5).alias("baja_mediana"), F.min("ofertas").alias("orden"))
            .orderBy("orden").drop("orden")),
        "por_tipo": _filas(concurridas.join(tipo, "tipo_contrato", "left").groupBy("tipo").agg(
            F.count("*").alias("adjudicaciones"), F.round(F.sum("importe_sin_iva")).alias("importe"),
            F.avg((F.col("ofertas") == 1).cast("double")).alias("una_oferta"),
            F.avg("ofertas").alias("ofertas_media"), F.avg("baja").alias("baja_media"))
            .where("adjudicaciones >= 100").orderBy(F.desc("importe"))),
        "por_procedimiento": _filas(concurridas.join(proc, "procedimiento", "left").groupBy("nombre_procedimiento").agg(
            F.count("*").alias("adjudicaciones"), F.round(F.sum("importe_sin_iva")).alias("importe"),
            F.avg((F.col("ofertas") == 1).cast("double")).alias("una_oferta"),
            F.avg("ofertas").alias("ofertas_media"))
            .where("adjudicaciones >= 100").orderBy(F.desc("adjudicaciones"))),
    })

    # El umbral del contrato menor: ¿se amontonan justo por debajo?
    menores = h.where("es_menor").withColumn(
        "grupo", F.when(F.col("tipo_contrato") == "3", "obras").otherwise("servicios_suministros"))
    hist = (menores.where((F.col("importe_sin_iva") > 0) & (F.col("importe_sin_iva") < 60_000))
            .groupBy("grupo", (F.floor(F.col("importe_sin_iva") / TRAMO_MENOR) * TRAMO_MENOR).cast("int").alias("desde"))
            .count().orderBy("grupo", "desde"))
    umbrales = {}
    for grupo, umbral in (("obras", config.UMBRAL_MENOR["obras"]), ("servicios_suministros", config.UMBRAL_MENOR["otros"])):
        g = menores.where(F.col("grupo") == grupo)
        umbrales[grupo] = {
            "umbral": umbral,
            "total": g.count(),
            "justo_debajo": g.where((F.col("importe_sin_iva") >= umbral * 0.95) & (F.col("importe_sin_iva") < umbral)).count(),
            "tramo_anterior": g.where((F.col("importe_sin_iva") >= umbral * 0.90) & (F.col("importe_sin_iva") < umbral * 0.95)).count(),
            "por_encima": g.where(F.col("importe_sin_iva") >= umbral).count(),
        }
    _guardar("umbral_menor", {"tramo": TRAMO_MENOR, "umbrales": umbrales, "histograma": _filas(hist)})

    # Varios contratos menores con el mismo proveedor, el mismo año y el mismo
    # tipo de prestación que juntos superan el umbral. No prueba que se haya
    # fraccionado un contrato (puede haber motivos legítimos), pero es el
    # patrón que revisan los órganos de control.
    umbral_fila = F.when(F.col("tipo_contrato") == "3", config.UMBRAL_MENOR["obras"]).otherwise(config.UMBRAL_MENOR["otros"])
    grupos = (menores.join(org_sk, "organismo_sk").where(F.col("division_cpv").isNotNull())
              .groupBy("org_id", "empresa_sk", "año", "division_cpv").agg(
                  F.count("*").alias("contratos"), F.round(F.sum("importe_sin_iva")).alias("importe"),
                  F.max(umbral_fila).alias("umbral"), F.round(F.max("importe_sin_iva")).alias("mayor"))
              .where((F.col("contratos") >= 3) & (F.col("importe") > F.col("umbral"))))
    _guardar("menores_repetidos", {
        "grupos": grupos.count(),
        "contratos": grupos.agg(F.sum("contratos")).first()[0] or 0,
        "importe": grupos.agg(F.sum("importe")).first()[0] or 0,
        "casos": _filas(grupos.join(org_actual.select("org_id", "organismo"), "org_id")
                        .join(emp.select("empresa_sk", F.col("nombre").alias("empresa"), "tipo"), "empresa_sk")
                        .join(cpv.withColumnRenamed("division", "division_cpv"), "division_cpv", "left")
                        .orderBy(F.desc("contratos"), F.desc("importe")).limit(60)
                        .select("organismo", "empresa", "año", "nombre_division", "contratos", "importe", "umbral", "mayor")),
    })

    # Por provincia y por sector
    _guardar("provincias", _filas(
        h.join(ter, "nuts").groupBy("nuts", "provincia", "comunidad").agg(
            F.count("*").alias("adjudicaciones"), F.round(F.sum("importe_sin_iva")).alias("importe"),
            F.avg(F.when(~F.col("es_menor"), (F.col("ofertas") == 1).cast("double"))).alias("una_oferta"),
            F.avg(F.col("adjudicatario_pyme").cast("double")).alias("pyme")).orderBy("nuts")))
    _guardar("sectores", _filas(
        h.join(cpv.withColumnRenamed("division", "division_cpv"), "division_cpv").groupBy("division_cpv", "nombre_division").agg(
            F.count("*").alias("adjudicaciones"), F.round(F.sum("importe_sin_iva")).alias("importe"),
            F.avg(F.when(~F.col("es_menor"), (F.col("ofertas") == 1).cast("double"))).alias("una_oferta"))
        .orderBy(F.desc("importe"))))

    # Calidad y volumen del pipeline
    cal = _t(spark, config.CALIDAD, "resultados")
    ultima = cal.agg(F.max("ejecutado")).first()[0]
    capas = {}
    for capa in (config.BRONCE, config.PLATA, config.ORO):
        for log in sorted(capa.glob("*/_delta_log")):
            capas[f"{capa.name}/{log.parent.name}"] = _t(spark, capa, log.parent.name).count()
    zips = json.loads((config.CRUDO / "manifiesto.json").read_text("utf-8"))
    _guardar("calidad", {
        "comprobaciones": _filas(cal.where(F.col("ejecutado") == ultima).drop("ejecucion").orderBy("tabla", "comprobacion")),
        "tablas": capas,
        "zips": len(zips),
        "zip_bytes": sum(z.get("bytes", 0) for z in zips.values()),
    })

    # Erratas de los anuncios: se enseñan tal como se publicaron, sin corregir.
    # Las que hacen imposible el importe quedan fuera de las sumas.
    e = (_t(spark, config.ORO, "hechos_adjudicacion").where(F.col("resultado").isin(*config.ADJUDICADO))
         .withColumn("clase", F.when(F.col("errata") == "coma", "coma").otherwise(F.coalesce("motivo_sospecha", "errata"))).where(F.col("clase").isNotNull())
         .withColumn("año", (F.col("fecha_adjudicacion_key") / 10000).cast("int")).where(F.col("año") >= config.DESDE)).persist()
    _guardar("erratas", {
        "clases": _filas(e.groupBy("clase").agg(F.count("*").alias("n"), F.round(F.sum("importe_sin_iva")).alias("importe"))
                         .orderBy(F.desc("n"))),
        "casos": _filas(e.where("clase in ('coma', 'supera_presupuesto', 'menor_imposible', 'listado_menores')")
                        .join(org_sk, "organismo_sk").join(org_actual.select("org_id", "organismo", "jerarquia"), "org_id")
                        .join(emp.select("empresa_sk", F.col("nombre").alias("empresa")), "empresa_sk", "left")
                        .join(lic.select("id_entrada", "objeto", "enlace", "importe_estimado"), "id_entrada")
                        .orderBy(F.desc("importe_sin_iva")).limit(60)
                        .select("organismo", "jerarquia", "empresa", F.substring("objeto", 1, 200).alias("objeto"), "clase",
                                "presupuesto_sin_iva", "importe_estimado", "importe_sin_iva", "fecha_adjudicacion_key", "enlace")),
    })
    e.unpersist()
    h.unpersist()
