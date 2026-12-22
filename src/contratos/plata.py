"""Plata: XML interpretado, versiones depuradas y empresas unificadas.

Tablas:
  plata/versiones      una fila por versión publicada de cada expediente
  plata/expedientes    el estado actual de cada expediente (MERGE incremental)
  plata/adjudicaciones una fila por lote y adjudicatario del estado actual
  plata/empresas       una fila por empresa tras unir NIF y variantes de nombre
  plata/lecturas_fallidas  entradas cuyo XML no se pudo leer

La Plataforma vuelve a publicar el expediente entero cada vez que cambia
(anuncio, adjudicación, formalización…), así que el mismo expediente aparece
muchas veces en bronce. Solo se interpretan las entradas de bronce cargadas
después de la última ejecución.
"""
from __future__ import annotations

import json
from datetime import datetime

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql import types as T

from . import config, nif
from .codice import leer_entrada
from .spark import existe, ruta

S, D, I, B = T.StringType(), T.DoubleType(), T.IntegerType(), T.BooleanType()
LISTA = T.ArrayType(S)


def _campos(*pares) -> T.StructType:
    return T.StructType([T.StructField(n, t) for n, t in pares])


ADJUDICATARIO = _campos(("id", S), ("esquema", S), ("nombre", S), ("nuts", S),
                        ("nif", S), ("tipo_nif", S), ("nombre_norm", S))
RESULTADO = _campos(
    ("lote", S), ("resultado", S), ("fecha_adjudicacion", S), ("ofertas", I), ("ofertas_pyme", I),
    ("oferta_minima", D), ("oferta_maxima", D), ("ofertas_anormales", B), ("adjudicatario_pyme", B),
    ("contrato", S), ("fecha_formalizacion", S), ("importe_sin_iva", D), ("importe_con_iva", D),
    ("adjudicatarios", T.ArrayType(ADJUDICATARIO)))
LOTE = _campos(("lote", S), ("objeto", S), ("importe_sin_iva", D), ("importe_con_iva", D),
               ("cpvs", LISTA), ("nuts", S))
VERSION = _campos(
    ("fuente", S), ("periodo", S), ("fichero", S), ("error", S),
    ("id_entrada", S), ("actualizado", S), ("enlace", S), ("expediente", S), ("estado", S),
    ("org_id", S), ("org_nif", S), ("org_dir3", S), ("org_nombre", S), ("org_tipo", S),
    ("org_actividad", S), ("org_ciudad", S), ("org_cp", S), ("org_jerarquia", LISTA),
    ("objeto", S), ("tipo_contrato", S), ("subtipo", S), ("importe_estimado", D),
    ("importe_sin_iva", D), ("importe_con_iva", D), ("cpvs", LISTA), ("nuts", S),
    ("duracion", D), ("duracion_unidad", S), ("procedimiento", S), ("urgencia", S),
    ("sistema", S), ("presentacion", S), ("sara", B), ("fecha_limite", S), ("financiacion", S),
    ("fecha_publicacion", S), ("fecha_anuncio", S),
    ("lotes", T.ArrayType(LOTE)), ("resultados", T.ArrayType(RESULTADO)))


MARGEN_PRESUPUESTO = 1.05  # holgura al comparar lo adjudicado en un lote con su presupuesto


def _leer(filas):
    """Se ejecuta en cada núcleo: XML -> diccionario, con la empresa ya normalizada."""
    for f in filas:
        base = {"fuente": f.fuente, "periodo": f.periodo, "fichero": f.fichero,
                "id_entrada": f.id_entrada, "actualizado": f.actualizado}
        try:
            d = leer_entrada(f.xml)
        except Exception as e:  # XML roto: se guarda aparte, no para el pipeline
            yield {**base, "error": f"{type(e).__name__}: {e}"[:500]}
            continue
        for r in d["resultados"]:
            for a in r["adjudicatarios"]:
                a["nif"] = nif.normalizar_nif(a["id"])
                a["tipo_nif"] = nif.tipo_nif(a["nif"])
                a["nombre_norm"] = nif.normalizar_nombre(a["nombre"])
        yield {**d, **base, "error": None}


def _estado() -> dict:
    p = config.PLATA / "_estado.json"
    return json.loads(p.read_text("utf-8")) if p.exists() else {}


def _guardar_estado(e: dict) -> None:
    config.PLATA.mkdir(parents=True, exist_ok=True)
    (config.PLATA / "_estado.json").write_text(json.dumps(e, indent=1), "utf-8")


def _versiones(spark: SparkSession, desde: str | None, fuente: str, periodo: str) -> DataFrame:
    bronce = (spark.read.format("delta").load(ruta(config.BRONCE, "entradas"))
              .where((F.col("fuente") == fuente) & (F.col("periodo") == periodo)))
    if desde:
        bronce = bronce.where(F.col("cargado") > F.to_timestamp(F.lit(desde)))
    filas = bronce.select("fuente", "periodo", "fichero", "id_entrada", "actualizado", "xml")
    leidas = spark.createDataFrame(filas.rdd.mapPartitions(_leer), VERSION)
    # Clave del órgano: su identificador en la Plataforma. Las plataformas
    # autonómicas no lo traen, ni el NIF: entonces, el nombre más sus órganos
    # superiores, porque hay cientos de órganos que se llaman solo "Alcaldía".
    superiores = F.array_join(F.array_sort("org_jerarquia"), " / ")
    org_clave = F.coalesce("org_id", F.concat(F.lit("NIF:"), "org_nif"),
                           F.concat(F.lit("NOMBRE:"), "org_nombre", F.lit(" @ "), superiores))
    return (leidas
            .withColumn("actualizado", F.col("actualizado").try_cast("timestamp"))
            .withColumn("año", F.year("actualizado"))
            .withColumn("org_clave", org_clave))


def _upsert(spark: SparkSession, df: DataFrame, tabla: str, claves: list[str],
            solo_si_mas_reciente: bool = False, particion: list[str] | None = None,
            filtro: str | None = None) -> None:
    destino = ruta(config.PLATA, tabla)
    if not existe(config.PLATA, tabla):
        w = df.write.format("delta")
        if particion:
            w = w.partitionBy(*particion)
        w.save(destino)
        return
    on = " AND ".join(f"t.{c} = s.{c}" for c in claves)
    if filtro:  # condición fija sobre la partición: el MERGE solo lee esa parte
        on += f" AND {filtro}"
    m = DeltaTable.forPath(spark, destino).alias("t").merge(df.alias("s"), on)
    if solo_si_mas_reciente:
        m = m.whenMatchedUpdateAll(condition="s.actualizado > t.actualizado")
    m.whenNotMatchedInsertAll().execute()


def versiones_y_expedientes(spark: SparkSession) -> None:
    """Interpreta lo nuevo de bronce ZIP a ZIP, para no tener millones de XML
    en memoria a la vez. Si se corta, repetirlo es seguro: los MERGE no
    duplican nada y la marca de agua solo avanza al final."""
    estado = _estado()
    desde = estado.get("bronce_hasta")
    bronce = spark.read.format("delta").load(ruta(config.BRONCE, "entradas"))
    marca = bronce.agg(F.max("cargado")).first()[0]
    if marca is None or (desde and marca.isoformat() <= desde):
        print("  sin entradas nuevas en bronce")
        return
    pendientes = bronce if not desde else bronce.where(F.col("cargado") > F.to_timestamp(F.lit(desde)))
    zips = [(r.fuente, r.periodo) for r in pendientes.select("fuente", "periodo").distinct()
            .orderBy("fuente", "periodo").collect()]
    ultima = Window.partitionBy("id_entrada").orderBy(F.col("actualizado").desc(), F.col("periodo").desc())
    total_v = total_f = 0
    for fuente, periodo in zips:
        t = datetime.now()
        nuevas = _versiones(spark, desde, fuente, periodo).persist(StorageLevel.DISK_ONLY)
        fallidas = nuevas.where(F.col("error").isNotNull()).select(
            "fuente", "periodo", "fichero", "id_entrada", "error")
        _upsert(spark, fallidas, "lecturas_fallidas", ["fuente", "periodo", "fichero", "id_entrada"])
        # La misma versión (id + fecha) puede venir en dos ZIP: se guarda una vez.
        buenas = (nuevas.where(F.col("error").isNull()).drop("error")
                  .dropDuplicates(["id_entrada", "actualizado"]))
        _upsert(spark, buenas, "versiones", ["id_entrada", "actualizado"], particion=["fuente", "año"],
                filtro=f"t.fuente = '{fuente}'")
        actuales = buenas.withColumn("n", F.row_number().over(ultima)).where("n = 1").drop("n")
        _upsert(spark, actuales, "expedientes", ["id_entrada"], solo_si_mas_reciente=True,
                particion=["fuente"], filtro=f"t.fuente = '{fuente}'")
        n_v, n_f = buenas.count(), fallidas.count()
        nuevas.unpersist()
        total_v, total_f = total_v + n_v, total_f + n_f
        print(f"  {fuente}/{periodo}: {n_v:,} versiones, {n_f:,} ilegibles "
              f"en {(datetime.now() - t).total_seconds():,.0f} s")
    print(f"  {total_v:,} versiones nuevas, {total_f:,} entradas ilegibles")
    estado["bronce_hasta"] = marca.isoformat()
    estado["ejecutado"] = datetime.now().isoformat(timespec="seconds")
    _guardar_estado(estado)


def retirados(spark: SparkSession) -> DataFrame:
    """Expedientes con marca de borrado posterior a su última versión."""
    if not existe(config.BRONCE, "borrados"):
        return spark.createDataFrame([], "id_entrada string")
    b = (spark.read.format("delta").load(ruta(config.BRONCE, "borrados"))
         .groupBy("id_entrada").agg(F.max(F.col("borrado").try_cast("timestamp")).alias("borrado")))
    e = spark.read.format("delta").load(ruta(config.PLATA, "expedientes")).select("id_entrada", "actualizado")
    return e.join(b, "id_entrada").where("borrado >= actualizado").select("id_entrada")


def repartir_lotes(filas: DataFrame) -> DataFrame:
    """Evita contar dos veces el dinero de un lote con varios resultados.

    1. La misma adjudicación publicada dos veces (como adjudicada y como
       formalizada) se queda en una fila.
    2. En los acuerdos marco cada ganador suele llevar el importe de todo el
       lote. Si la suma no cabe en el presupuesto, el lote vale:
         - lo que dice un solo resultado, si todos repiten el mismo importe;
         - el presupuesto (o el mayor importe), si son distintos.
       y se reparte en proporción. Sin presupuesto del lote se compara con el
       valor estimado del expediente; si los importes son iguales, se cuenta
       uno. Si la suma cabe en el presupuesto, no se toca nada.
    """
    empresa = F.coalesce("adj_nif", "adj_nombre_norm")
    importe = F.col("importe_resultado_sin_iva")
    gemelas = Window.partitionBy("id_entrada", "lote", empresa, importe).orderBy(
        F.col("fecha_formalizacion").desc_nulls_last(), F.col("resultado").desc())
    filas = (filas.withColumn("_n", F.row_number().over(gemelas))
             .where(empresa.isNull() | importe.isNull() | F.col("lote_sin_identificar") | (F.col("_n") == 1)).drop("_n"))

    # Si el expediente va por lotes pero el resultado no dice cuál, cada
    # resultado puede ser un lote distinto: no se pueden comparar.
    lote = Window.partitionBy("id_entrada", "lote", "resultado_adjudicado")
    comparable = F.col("resultado_adjudicado") & ~F.col("lote_sin_identificar")
    filas = (filas
             .withColumn("ganadores_lote", F.when(comparable, F.count(importe).over(lote)).otherwise(F.lit(1)))
             .withColumn("_suma", F.sum("importe_sin_iva").over(lote))
             .withColumn("_mayor", F.max(importe).over(lote))
             .withColumn("_menor", F.min(importe).over(lote)))
    presupuesto = F.when(F.col("presupuesto_sin_iva") > 0, F.col("presupuesto_sin_iva"))
    estimado = F.when(F.col("importe_estimado") > 0, F.col("importe_estimado"))
    iguales = F.col("_mayor") == F.col("_menor")
    techo = F.coalesce(presupuesto, estimado)
    no_cabe = F.when(presupuesto.isNull() & iguales, F.lit(True)).otherwise(
        F.coalesce(F.col("_suma") > techo * MARGEN_PRESUPUESTO, F.lit(False)))
    total = F.when(iguales, F.col("_mayor")).otherwise(F.greatest("_mayor", techo))
    ajustar = (F.col("ganadores_lote") > 1) & (F.col("_suma") > 0) & no_cabe
    return (filas
            .withColumn("importe_sin_iva", F.when(ajustar, F.col("importe_sin_iva") * total / F.col("_suma"))
                        .otherwise(F.col("importe_sin_iva")))
            .withColumn("importe_repartido", F.coalesce(ajustar, F.lit(False)))
            .drop("_suma", "_mayor", "_menor", "resultado_adjudicado", "lote_sin_identificar", "importe_estimado"))


def adjudicaciones(spark: SparkSession) -> None:
    """Expedientes actuales -> una fila por (expediente, lote, adjudicatario)."""
    exp = (spark.read.format("delta").load(ruta(config.PLATA, "expedientes"))
           .join(retirados(spark), "id_entrada", "left_anti"))
    res = exp.select(
        "fuente", "id_entrada", "expediente", "estado", "org_clave", "objeto", "tipo_contrato",
        "procedimiento", "cpvs", "nuts", "importe_sin_iva", "importe_estimado", "lotes", "fecha_publicacion",
        F.posexplode("resultados").alias("n_resultado", "r"))
    lote_id = F.coalesce(F.col("r.lote"), F.lit("0"))
    # Presupuesto del lote si el expediente va por lotes; si no, el del expediente.
    lote = F.filter("lotes", lambda l: l["lote"] == F.col("r.lote"))
    presupuesto = F.coalesce(F.try_element_at(lote, F.lit(1))["importe_sin_iva"],
                             F.when(F.size("lotes") <= 1, F.col("importe_sin_iva")))
    cpv = F.coalesce(F.try_element_at(F.try_element_at(lote, F.lit(1))["cpvs"], F.lit(1)), F.try_element_at("cpvs", F.lit(1)))
    n_adj = F.greatest(F.size("r.adjudicatarios"), F.lit(1))
    filas = (res.select(
        "*", lote_id.alias("lote"), presupuesto.alias("presupuesto_sin_iva"), cpv.alias("cpv"),
        n_adj.alias("n_adjudicatarios"),
        F.explode_outer("r.adjudicatarios").alias("a"))
        .select(
            "fuente", "id_entrada", "expediente", "estado", "org_clave", "lote", "objeto", "tipo_contrato",
            "procedimiento", "cpv", "nuts",
            F.col("r.resultado").alias("resultado"),
            # Las plataformas autonómicas no publican la fecha de adjudicación,
            # solo la de formalización del contrato.
            F.coalesce(F.col("r.fecha_adjudicacion").try_cast("date"),
                       F.col("r.fecha_formalizacion").try_cast("date")).alias("fecha_adjudicacion"),
            F.col("r.fecha_formalizacion").try_cast("date").alias("fecha_formalizacion"),
            F.col("fecha_publicacion").try_cast("date").alias("fecha_publicacion"),
            F.col("r.ofertas").alias("ofertas"),
            F.col("r.ofertas_pyme").alias("ofertas_pyme"),
            F.col("r.adjudicatario_pyme").alias("adjudicatario_pyme"),
            F.col("r.ofertas_anormales").alias("ofertas_anormales"),
            "presupuesto_sin_iva",
            F.col("r.importe_sin_iva").alias("importe_resultado_sin_iva"),
            # Si un mismo resultado tiene varios adjudicatarios, el importe se reparte.
            (F.col("r.importe_sin_iva") / F.col("n_adjudicatarios")).alias("importe_sin_iva"),
            "n_adjudicatarios", "importe_estimado",
            F.col("r.resultado").isin(*config.ADJUDICADO).alias("resultado_adjudicado"),
            (F.col("r.lote").isNull() & (F.size("lotes") > 1)).alias("lote_sin_identificar"),
            F.col("a.id").alias("adj_id"), F.col("a.nif").alias("adj_nif"),
            F.col("a.tipo_nif").alias("adj_tipo_nif"), F.col("a.nombre").alias("adj_nombre"),
            F.col("a.nombre_norm").alias("adj_nombre_norm"), F.col("a.nuts").alias("adj_nuts"),
        ))
    repartir_lotes(filas).write.format("delta").mode("overwrite").option("overwriteSchema", True).save(
        ruta(config.PLATA, "adjudicaciones"))


def empresas(spark: SparkSession) -> None:
    """Resolución de entidades: un identificador estable por empresa.

    1. Con NIF válido, la clave es el NIF.
    2. Sin NIF válido, si el nombre normalizado coincide con el nombre
       principal de una única empresa con NIF, se le asigna ese NIF.
    3. Si no, la clave es el propio nombre normalizado.
    """
    adj = spark.read.format("delta").load(ruta(config.PLATA, "adjudicaciones")).where(
        F.col("adj_nombre_norm").isNotNull() | F.col("adj_nif").isNotNull())
    valido = F.col("adj_tipo_nif").isin("empresa", "persona", "extranjero")

    con_nif = adj.where(valido)
    nombres = con_nif.groupBy("adj_nif", "adj_nombre_norm").agg(F.count("*").alias("n"))
    principal = (nombres.withColumn("k", F.row_number().over(
        Window.partitionBy("adj_nif").orderBy(F.desc("n"), "adj_nombre_norm"))).where("k = 1"))
    unico = (principal.groupBy("adj_nombre_norm").agg(F.count("*").alias("nifs"), F.first("adj_nif").alias("nif_por_nombre"))
             .where("nifs = 1").drop("nifs"))

    claves = (adj.join(unico, "adj_nombre_norm", "left")
              .withColumn("clave", F.when(valido, F.col("adj_nif"))
                          .when(F.col("nif_por_nombre").isNotNull(), F.col("nif_por_nombre"))
                          .otherwise(F.concat(F.lit("NOMBRE:"), F.col("adj_nombre_norm"))))
              .withColumn("metodo", F.when(valido, "nif").when(F.col("nif_por_nombre").isNotNull(), "nombre_unico")
                          .otherwise("solo_nombre")))
    claves.select("id_entrada", "lote", "adj_id", "adj_nombre", "clave", "metodo").dropDuplicates(
        ["id_entrada", "lote", "adj_id", "adj_nombre"]).write.format("delta").mode("overwrite").save(
        ruta(config.PLATA, "empresa_por_adjudicacion"))

    # Algunas plataformas, si falta el nombre, ponen "Empresa B12345678": se
    # usa solo si no hay ningún nombre de verdad.
    relleno = F.col("adj_nombre").rlike(r"(?i)^empresa [a-z0-9]+$")
    # Algunas UTE se publican con el NIF de una de sus empresas: ese NIF no es
    # de la UTE (los de las UTE empiezan por U), así que su nombre no vale.
    es_ute = F.udf(lambda n, nombre: nif.es_ute(n, nombre), B)
    nombre_ajeno = F.coalesce(~F.col("clave").startswith("U") & ~F.col("clave").startswith("NOMBRE:")
                              & es_ute(F.lit(None).cast("string"), F.col("adj_nombre")), F.lit(False))
    # Primero el nombre normalizado más repetido; dentro de él, la grafía más usada.
    por_norma = Window.partitionBy("clave", "adj_nombre_norm")
    nombre_canonico = (claves.where(F.col("adj_nombre").isNotNull())
                       .groupBy("clave", "adj_nombre", "adj_nombre_norm").agg(F.count("*").alias("n"))
                       .withColumn("n_norma", F.sum("n").over(por_norma))
                       .withColumn("k", F.row_number().over(Window.partitionBy("clave").orderBy(
                           relleno.asc(), nombre_ajeno.asc(), F.desc("n_norma"), F.desc("n"), "adj_nombre")))
                       .where("k = 1").select("clave", F.col("adj_nombre").alias("nombre")))
    tipo = F.when(F.col("clave").startswith("NOMBRE:"), "sin_nif").otherwise(F.first("adj_tipo_nif", ignorenulls=True))
    resumen = (claves.groupBy("clave").agg(
        tipo.alias("tipo"),
        F.countDistinct("adj_nombre").alias("variantes_nombre"),
        F.countDistinct("adj_nif").alias("variantes_nif"),
        F.mode("adj_nuts").alias("nuts"),
        F.count("*").alias("adjudicaciones"),
        F.collect_set("metodo").alias("metodos")))
    forma = F.create_map(*[x for k, v in nif.FORMA_CIF.items() for x in (F.lit(k), F.lit(v))])
    (resumen.join(nombre_canonico, "clave", "left")
     .withColumn("nif", F.when(~F.col("clave").startswith("NOMBRE:"), F.col("clave")))
     .withColumn("es_ute", es_ute("nif", "nombre"))
     .withColumn("forma_juridica", F.when(F.col("tipo") == "empresa", forma[F.substring("nif", 1, 1)])
                 .when(F.col("tipo") == "persona", F.lit("Persona física")))
     .write.format("delta").mode("overwrite").option("overwriteSchema", True)
     .save(ruta(config.PLATA, "empresas")))


def ejecutar(spark: SparkSession) -> None:
    versiones_y_expedientes(spark)
    adjudicaciones(spark)
    empresas(spark)
    for t in ("versiones", "expedientes", "adjudicaciones", "empresas"):
        n = spark.read.format("delta").load(ruta(config.PLATA, t)).count()
        print(f"  plata/{t}: {n:,} filas")
