"""Oro: modelo en estrella.

  hechos_adjudicacion  grano: expediente x lote x adjudicatario (estado actual)
  hechos_licitacion    grano: expediente (estado actual)
  dim_organismo        SCD tipo 2: una fila por cada versión de los datos del órgano
  dim_empresa          una fila por empresa unificada (personas físicas anonimizadas)
  dim_fecha, dim_cpv, dim_territorio, dim_tipo_contrato, dim_procedimiento,
  dim_resultado, dim_estado

Las adjudicaciones enlazan con la versión del órgano vigente el día de la
adjudicación (unión por intervalo de validez), no con la de hoy: si un
ayuntamiento cambió de nombre en 2025, sus contratos de 2024 salen con el
nombre de entonces.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from . import config, nif
from .spark import ruta

# Un importe adjudicado más de diez veces mayor que el presupuesto, o de más
# de 1.000 millones sin presupuesto con que compararlo, es casi siempre un
# error al teclearlo (comas, céntimos o IVA). No se borra: se marca y se deja
# fuera de las sumas.
FACTOR_SOSPECHOSO = 5
MAXIMO_MENOR = 60_500      # 50.000 €, el límite más alto (investigación), con IVA
LISTADO = r"(relaci[oó]n?|listado|llistat) (de |dels? )?(los )?contrat\w* men|^contratos menores"
TECHO_SIN_PRESUPUESTO = 1e9
TITULO_MARCO = r"^.{0,12}(acuerdo marco|acord marc|acordo marco)"   # no todos se declaran como tales
MINIMO_CREIBLE = 0.10  # por debajo del 10 % del presupuesto es un precio unitario o simbólico


def _plata(spark: SparkSession, tabla: str) -> DataFrame:
    return spark.read.format("delta").load(ruta(config.PLATA, tabla))


def _semilla(spark: SparkSession, nombre: str) -> DataFrame:
    return spark.read.option("header", True).csv(str(config.SEMILLAS / f"{nombre}.csv"))


def _guardar(df: DataFrame, tabla: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(ruta(config.ORO, tabla))
    print(f"  oro/{tabla}: {df.sparkSession.read.format('delta').load(ruta(config.ORO, tabla)).count():,} filas")


def dim_fecha(spark: SparkSession) -> DataFrame:
    meses = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto",
             "septiembre", "octubre", "noviembre", "diciembre"]
    d = spark.sql("select explode(sequence(date'2010-01-01', date'2030-12-31')) as fecha")
    return d.select(
        F.date_format("fecha", "yyyyMMdd").cast("int").alias("fecha_key"), "fecha",
        F.year("fecha").alias("año"), F.quarter("fecha").alias("trimestre"),
        F.month("fecha").alias("mes"),
        F.element_at(F.array(*map(F.lit, meses)), F.month("fecha")).alias("nombre_mes"),
        F.dayofweek("fecha").alias("dia_semana"),
        F.date_format("fecha", "yyyy-MM").alias("año_mes"))


def dim_organismo(spark: SparkSession) -> DataFrame:
    """SCD2 a partir del historial de versiones.

    Cada versión de un expediente trae los datos de su órgano en ese momento,
    pero no todas los traen completos: unas llevan el DIR3 y otras no. Para no
    abrir una fila nueva por cada hueco, se hace una foto diaria del órgano
    (el valor más repetido de cada atributo ese día), los huecos se rellenan
    con el último valor conocido y solo un cambio real abre versión nueva.
    """
    atributos = ["org_nombre", "org_nif", "org_dir3", "org_tipo", "org_ciudad", "org_jerarquia"]
    v = (_plata(spark, "versiones")
         .withColumn("dia", F.to_date("actualizado"))
         .withColumn("org_jerarquia", F.when(F.size("org_jerarquia") > 0, F.col("org_jerarquia"))))
    foto = v.groupBy(F.col("org_clave").alias("org_id"), "dia").agg(
        *[F.mode(c).alias(c) for c in atributos])
    orden = Window.partitionBy("org_id").orderBy("dia")
    hasta_hoy = orden.rowsBetween(Window.unboundedPreceding, 0)
    for c in atributos:
        foto = foto.withColumn(c, F.last(c, ignorenulls=True).over(hasta_hoy))
    foto = foto.withColumn("huella", F.xxhash64(*atributos))
    cambios = (foto.withColumn("previa", F.lag("huella").over(orden))
               .where(F.col("previa").isNull() | (F.col("previa") != F.col("huella"))))
    scd = (cambios
           .withColumn("valido_desde", F.col("dia").cast("timestamp"))
           .withColumn("valido_hasta", F.lead("dia").over(orden).cast("timestamp"))
           .withColumn("actual", F.col("valido_hasta").isNull())
           .withColumn("version", F.row_number().over(orden)))
    j = F.col("org_jerarquia")
    return scd.select(
        F.xxhash64("org_id", "valido_desde").alias("organismo_sk"), "org_id",
        F.col("org_nombre").alias("nombre"), F.col("org_nif").alias("nif"), F.col("org_dir3").alias("dir3"),
        F.col("org_tipo").alias("tipo"), F.col("org_ciudad").alias("ciudad"),
        # Jerarquía de la Plataforma: Sector Público > ENTIDADES LOCALES > Comunidad > Provincia > …
        # Solo la Plataforma estatal ordena la jerarquía desde "Sector Público";
        # las autonómicas la mandan en otro orden y no se puede usar por niveles.
        F.when(F.try_element_at(j, F.lit(1)) == "Sector Público", F.try_element_at(j, F.lit(2))).alias("ambito"),
        F.when(F.try_element_at(j, F.lit(1)) == "Sector Público", F.try_element_at(j, F.lit(3))).alias("nivel_3"),
        F.array_join(j, " > ").alias("jerarquia"),
        "valido_desde", "valido_hasta", "actual", "version")


def dim_empresa(spark: SparkSession) -> DataFrame:
    """Las personas físicas (autónomos) se anonimizan: el dato es público, pero
    publicar su nombre y DNI en un panel no aporta nada al análisis."""
    e = _plata(spark, "empresas")
    # Además de los DNI y NIE, los autónomos publicados sin NIF cuyo nombre es
    # claramente el de una persona.
    parece_persona = F.udf(lambda nombre: nif.parece_persona(nombre), "boolean")
    persona = (F.col("tipo") == "persona") | F.coalesce(parece_persona("nombre"), F.lit(False))
    return e.select(
        F.xxhash64("clave").alias("empresa_sk"),
        F.when(persona, F.concat(F.lit("PF-"), F.substring(F.sha2("clave", 256), 1, 10))).otherwise(F.col("clave")).alias("clave"),
        F.when(persona, F.lit(None)).otherwise(F.col("nif")).alias("nif"),
        F.when(persona, F.lit("Persona física")).otherwise(F.col("nombre")).alias("nombre"),
        F.when(persona, F.lit("persona")).otherwise(F.col("tipo")).alias("tipo"),
        "forma_juridica", "es_ute", "variantes_nombre", "nuts")


def dim_cpv(spark: SparkSession) -> DataFrame:
    c = _semilla(spark, "cpv").withColumn("codigo", F.substring("codigo", 1, 8))
    divisiones = c.where(F.col("codigo").endswith("000000")).select(
        F.substring("codigo", 1, 2).alias("division"), F.col("nombre").alias("nombre_division"))
    return (c.withColumn("division", F.substring("codigo", 1, 2))
            .join(divisiones, "division", "left")
            .select(F.col("codigo").alias("cpv"), "nombre", "division", "nombre_division"))


def dim_territorio(spark: SparkSession) -> DataFrame:
    n = _semilla(spark, "nuts")
    ccaa = n.where(F.length("codigo") == 4).select(F.col("codigo").alias("ccaa"), F.col("nombre").alias("comunidad"))
    return (n.where(F.length("codigo") == 5)
            .withColumn("ccaa", F.substring("codigo", 1, 4))
            .join(ccaa, "ccaa", "left")
            .select(F.col("codigo").alias("nuts"), F.col("nombre").alias("provincia"), "ccaa", "comunidad"))


def revisar_importe():
    """Devuelve (es_menor, motivo): si se publicó como contrato menor y, cuando
    el importe no puede ser el de un contrato, por qué. No cambia ningún dato."""
    presupuesto, estimado, importe = F.col("presupuesto_sin_iva"), F.col("importe_estimado"), F.col("importe_resultado_sin_iva")
    # El presupuesto a veces es de un año y el importe, de todo el contrato: se
    # compara con el mayor de los dos, presupuesto y valor estimado. En ventas y
    # concesiones se puja al alza, así que se admite más margen.
    techo = F.greatest(F.when(presupuesto > 0, presupuesto), F.when(estimado > 0, estimado))
    factor = F.when(F.col("tipo_contrato").isin("1", "2", "3"), FACTOR_SOSPECHOSO).otherwise(FACTOR_SOSPECHOSO * 2)
    declarado = F.coalesce((F.col("procedimiento") == "6") | (F.col("fuente") == "menores"), F.lit(False))
    # Ninguna ley permite un contrato menor tan grande. Las obras de emergencia
    # publicadas como menores son reales y se dejan como las declaró el órgano;
    # el resto son erratas o listados trimestrales en una sola entrada.
    enorme = declarado & F.coalesce(importe > MAXIMO_MENOR, F.lit(False))
    emergencia = F.lower("objeto").contains("emergenc")
    listado = declarado & (importe > config.UMBRAL_MENOR["otros"]) & F.lower("objeto").rlike(LISTADO)
    motivo = (F.when(importe > techo * factor, "supera_presupuesto")
              .when(~F.coalesce(presupuesto > 0, F.lit(False)) & (importe > TECHO_SIN_PRESUPUESTO), "sin_presupuesto")
              .when(listado, "listado_menores")
              .when(enorme & ~F.coalesce(emergencia, F.lit(False)), "menor_imposible"))
    return declarado, motivo


def marcos_con_derivados(filas: DataFrame) -> DataFrame:
    """Lotes de acuerdos marco cuyo dinero ya está en sus contratos derivados.

    El importe de un acuerdo marco es un tope; lo que se gasta son los
    contratos basados en él, que se publican aparte. Sumar los dos cuenta el
    dinero dos veces. No hay un enlace entre ambos, así que se exige que después
    se haya adjudicado un contrato basado a un ganador del lote: lo puede firmar
    el mismo órgano u otro de la misma entidad (mismo NIF) y el mismo tipo de compra.
    """
    titulo = F.lower(F.coalesce("objeto", F.lit("")))
    declarado = F.coalesce(F.col("sistema") == "1", F.lit(False))
    marco = declarado | (~F.coalesce(F.col("sistema") == "3", F.lit(False)) & titulo.rlike(TITULO_MARCO) & ~titulo.rlike("basad|basat|derivad"))
    filas = filas.withColumn("division", F.substring("cpv", 1, 2)).withColumn("declarado", declarado).withColumn("marco", marco)
    basados = filas.where("sistema = '3'")
    encontrados = None
    for claves, marcos in ((["org_clave", "clave"], filas.where("declarado")), (["org_nif", "division", "clave"], filas.where("marco"))):
        ultimo = basados.groupBy(*claves).agg(F.max("fecha_adjudicacion").alias("ultimo"))
        parte = marcos.join(ultimo, claves).where("ultimo >= fecha_adjudicacion").select("id_entrada", "lote")
        encontrados = parte if encontrados is None else encontrados.union(parte)
    return encontrados.distinct().withColumn("marco_con_derivados", F.lit(True))


def publicados_dos_veces(filas: DataFrame) -> DataFrame:
    """Adjudicaciones que repiten otra: mismo ganador e importe al céntimo.

    Pasa cuando la central de compras del Estado y el organismo que compra
    publican los dos el contrato (se queda el del comprador) y cuando un órgano
    publica dos veces el mismo expediente (se queda el último).
    """
    central = F.coalesce(F.col("org_nombre").rlike("(?i)racionalizaci.n y centralizaci.n de la contrataci"), F.lit(False))
    clave = ["id_entrada", "lote", "clave"]
    filas = filas.where((F.col("importe_resultado_sin_iva") > 1000) & F.col("fecha_adjudicacion").isNotNull()).withColumn("central", central)
    comprador = filas.where("not central").select(
        F.col("clave").alias("c2"), F.col("importe_resultado_sin_iva").alias("i2"), F.col("fecha_adjudicacion").alias("f2"))
    # Con un importe redondo podría ser casualidad.
    compras = (filas.where("central and importe_resultado_sin_iva % 100 <> 0")
               .join(comprador, (F.col("clave") == F.col("c2")) & (F.col("importe_resultado_sin_iva") == F.col("i2"))
                     & (F.abs(F.datediff("fecha_adjudicacion", "f2")) <= 31), "left_semi").select(*clave))
    mismo = Window.partitionBy("org_clave", F.regexp_replace(F.upper("expediente"), r"\W", ""), "lote", "clave", "objeto",
                               "importe_resultado_sin_iva", "fecha_adjudicacion")
    otra_vez = (filas.where("expediente is not null and objeto is not null and coalesce(procedimiento, '') <> '6' and fuente <> 'menores'")
                .withColumn("ultima", F.max("id_entrada").over(mismo)).where("id_entrada <> ultima").select(*clave))
    return compras.union(otra_vez).distinct().withColumn("repetida", F.lit(True))


def hechos_adjudicacion(spark: SparkSession, organismos: DataFrame) -> DataFrame:
    a = _plata(spark, "adjudicaciones")
    m = _plata(spark, "empresa_por_adjudicacion")
    claves = ["id_entrada", "lote", "adj_id", "adj_nombre"]
    a = a.join(m.select(*claves, "clave"),
               [a[c].eqNullSafe(m[c]) for c in claves], "left").drop(*[m[c] for c in claves])
    exp = _plata(spark, "expedientes").select("id_entrada", "actualizado", "sistema", "org_nombre")
    a = a.join(exp, "id_entrada", "left")
    efectivas = a.where(F.col("resultado").isin(*config.ADJUDICADO) & F.col("clave").isNotNull())
    a = a.join(marcos_con_derivados(efectivas), ["id_entrada", "lote"], "left")
    a = a.join(publicados_dos_veces(efectivas), ["id_entrada", "lote", "clave"], "left")

    # Versión del órgano vigente en la fecha de adjudicación.
    momento = F.coalesce(F.col("fecha_adjudicacion").cast("timestamp"), F.col("actualizado"))
    o = organismos.select("organismo_sk", F.col("org_id").alias("o_id"), "valido_desde", "valido_hasta")
    a = a.withColumn("momento", momento)
    vigente = (F.col("org_clave") == F.col("o_id")) & (F.col("momento") >= F.col("valido_desde")) & \
              (F.col("valido_hasta").isNull() | (F.col("momento") < F.col("valido_hasta")))
    a = a.join(o, vigente, "left")
    # Si la adjudicación es anterior a la primera versión conocida, la primera.
    primera = organismos.where("version = 1").select(F.col("org_id").alias("p_id"), F.col("organismo_sk").alias("sk_primera"))
    a = a.join(primera, a.org_clave == primera.p_id, "left")

    presupuesto = F.col("presupuesto_sin_iva")
    importe = F.col("importe_resultado_sin_iva")
    es_menor, motivo = revisar_importe()
    a = a.withColumn("es_menor", es_menor).withColumn("motivo_sospecha", motivo)
    sospechoso = F.col("motivo_sospecha").isNotNull()
    return a.select(
        "id_entrada", "expediente", "lote", "fuente",
        F.date_format("fecha_adjudicacion", "yyyyMMdd").cast("int").alias("fecha_adjudicacion_key"),
        F.date_format("fecha_publicacion", "yyyyMMdd").cast("int").alias("fecha_publicacion_key"),
        F.coalesce("organismo_sk", "sk_primera").alias("organismo_sk"),
        # xxhash64(NULL) no es NULL: sin adjudicatario (desierto) no hay empresa.
        F.when(F.col("clave").isNotNull(), F.xxhash64("clave")).alias("empresa_sk"),
        F.substring("cpv", 1, 8).alias("cpv"), F.substring("cpv", 1, 2).alias("division_cpv"),
        F.substring("nuts", 1, 5).alias("nuts"),
        "tipo_contrato", "procedimiento", "resultado",
        "es_menor",
        "ofertas", "ofertas_pyme", "adjudicatario_pyme", "ofertas_anormales", "n_adjudicatarios",
        "presupuesto_sin_iva", "importe_sin_iva",
        "ganadores_lote", "importe_repartido", "errata",
        F.coalesce("marco_con_derivados", F.lit(False)).alias("marco_con_derivados"),
        F.coalesce("repetida", F.lit(False)).alias("repetida"),
        # Solo con un ganador por lote y sin importes simbólicos: los precios
        # unitarios (0,01 €) y los acuerdos marco parecerían rebajas del 100 %.
        # Una oferta no puede superar el presupuesto: si lo hace, uno de los dos
        # datos está mal (o es una venta) y no hay rebaja que medir.
        F.when((presupuesto > 0) & importe.between(presupuesto * MINIMO_CREIBLE, presupuesto * 1.01) & (F.col("ganadores_lote") == 1) & ~sospechoso,
               F.round(1 - importe / presupuesto, 4)).alias("baja"),
        sospechoso.alias("importe_sospechoso"), "motivo_sospecha")


def hechos_licitacion(spark: SparkSession) -> DataFrame:
    e = _plata(spark, "expedientes")
    from .plata import retirados
    e = e.join(retirados(spark), "id_entrada", "left_anti")
    resultados = F.transform("resultados", lambda r: r["resultado"])
    return e.select(
        "id_entrada", "expediente", "fuente", "estado", "enlace", "objeto", F.col("org_clave").alias("org_id"),
        F.date_format(F.col("fecha_publicacion").try_cast("date"), "yyyyMMdd").cast("int").alias("fecha_publicacion_key"),
        F.substring(F.try_element_at("cpvs", F.lit(1)), 1, 2).alias("division_cpv"),
        F.substring("nuts", 1, 5).alias("nuts"),
        "tipo_contrato", "procedimiento", "sara",
        F.greatest(F.size("lotes"), F.lit(1)).alias("lotes"),
        "importe_sin_iva", "importe_estimado",
        (F.size("resultados") > 0).alias("con_resultado"),
        # Desierta: hay resultados y ninguno es una adjudicación o formalización.
        ((F.size("resultados") > 0) & ~F.exists(resultados, lambda c: c.isin("1", "2", "8", "9", "10", "11"))).alias("desierta"),
        "actualizado")


def ejecutar(spark: SparkSession) -> None:
    _guardar(dim_fecha(spark), "dim_fecha")
    _guardar(dim_organismo(spark), "dim_organismo")
    organismos = spark.read.format("delta").load(ruta(config.ORO, "dim_organismo"))
    _guardar(dim_empresa(spark), "dim_empresa")
    _guardar(dim_cpv(spark), "dim_cpv")
    _guardar(dim_territorio(spark), "dim_territorio")
    for nombre in ("tipo_contrato", "procedimiento", "resultado", "estado", "tipo_organismo"):
        _guardar(_semilla(spark, nombre), f"dim_{nombre}")
    _guardar(hechos_adjudicacion(spark, organismos), "hechos_adjudicacion")
    _guardar(hechos_licitacion(spark), "hechos_licitacion")
