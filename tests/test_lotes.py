"""Reparto del importe en lotes con varios ganadores. Necesita Spark: se ejecuta
en el contenedor (run.ps1 tests) y se salta en GitHub Actions."""
import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

COLUMNAS = ("id_entrada string, lote string, adj_nif string, adj_nombre_norm string, resultado string, "
            "fecha_formalizacion string, importe_resultado_sin_iva double, presupuesto_sin_iva double, "
            "importe_estimado double, lote_sin_identificar boolean, adj_tipo_nif string")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


def fila(caso, nif, importe, presupuesto=None, estimado=None, resultado="9", formalizado="2025-01-01", sin_lote=False):
    return (caso, "1", nif, None, resultado, formalizado, importe, presupuesto, estimado, sin_lote, "empresa")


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


def test_nif_de_relleno_no_une_ganadores(spark):
    """Dos empresas con el NIF A00000000 y el mismo importe son dos ganadores."""
    from pyspark.sql import functions as F
    from contratos.plata import repartir_lotes
    filas = [("x", "1", "A00000000", n, "9", "2025-01-01", 40.0, 100.0, None, False, "invalido") for n in ("URBASER SA", "TELEFONICA SA")]
    df = (spark.createDataFrame(filas, COLUMNAS).withColumn("resultado_adjudicado", F.lit(True))
          .withColumn("importe_sin_iva", F.col("importe_resultado_sin_iva")))
    assert repartir_lotes(df).count() == 2


def test_señalar_erratas(spark):
    """Se señalan, pero el importe publicado no se toca."""
    from contratos.plata import señalar_erratas
    casos = [  # caso, importe, presupuesto, con IVA, adjudicado con IVA, estimado, ganadores
        ("iva", 12100.0, 10000.0, 12100.0, 12100.0, None, 1),
        ("coma", 36650000.0, 366500.0, 443465.0, None, 366500.0, 1),
        ("coma_dos", 36650000.0, 366500.0, 443465.0, None, None, 2),
        ("normal", 9500.0, 10000.0, 12100.0, 11495.0, None, 1),
        # El importe con IVA es mayor todavía: no es la misma errata.
        ("otro_iva", 12100.0, 10000.0, 12100.0, 14641.0, None, 1),
        # Cien veces el precio de una unidad, pero cabe en el valor estimado.
        ("unitario", 200000.0, 2000.0, 2420.0, None, 250000.0, 1),
        ("propio", 9500.0, 10000.0, 12100.0, 11495.0, None, 1),
        ("a_ojo", 21022357.0, 214842.69, 259959.65, None, 214842.69, 1),
    ]
    df = spark.createDataFrame([(c, i, i / n, p, pi, ci, e, n, "P0900000A" if c == "propio" else "B82173451", "P0900000A")
                                for c, i, p, pi, ci, e, n in casos],
                               "caso string, importe_resultado_sin_iva double, importe_sin_iva double, presupuesto_sin_iva double, "
                               "presupuesto_con_iva double, importe_resultado_con_iva double, importe_estimado double, n_adjudicatarios int, "
                               "adj_nif string, org_nif string")
    filas = señalar_erratas(df).collect()
    assert {f.caso: f.errata for f in filas} == {"iva": "iva", "coma": "coma", "coma_dos": "coma", "normal": None,
                                                 "otro_iva": None, "unitario": None, "propio": "nif_organo", "a_ojo": None}
    assert {f.caso: f.importe_resultado_sin_iva for f in filas} == {c[0]: c[1] for c in casos}


def test_asignar_empresa(spark):
    from contratos import nif
    from contratos.plata import asignar_empresa
    casos = ([("A28006104", "Airbus Defence and Space, S.A.", None)] * 6 + [("B82736471", "Getinge Group Spain SL", None)] * 6
             + [("B82173451", "Stryker Iberia SL", None)] * 6 + [("A28003119", "Compañía Española de Petróleos SA", None)] * 6
             + [("U22916944", "UTE Ambuvital y SSG", None)]
             + [("A28006104", "UTE ITS-C", None), ("A28006104", "UTE Ambuvital y SSG", None), ("B82173451", "GETINGE GROUP SPAIN, S.L.", None),
                ("A28003119", "MOEVE S.A.", None), ("A00000000", "URBASER, S.A.", None), ("A86868239", "Aceros del Norte SL", "A86868239"),
                ("A86868239", "Renfe Ingeniería y Mantenimiento SA", None), ("A86868239", "Renfe Ingeniería y Mantenimiento SA", None),
                (None, "Stryker Iberia, S.L.", None), ("A28006104", "Obras Uno, S.A. - Caminos Dos, S.L.", None)])
    # Dos nombres de una misma empresa: lo usan tres órganos distintos.
    casos += [("A28006104", "Aviones, S.A. - Aeros, S.A.", None)] * 3
    df = spark.createDataFrame([(n, x, o, nif.tipo_nif(n), nif.normalizar_nombre(x), f"organo {i}") for i, (n, x, o) in enumerate(casos)],
                               "adj_nif string, adj_nombre string, org_nif string, adj_tipo_nif string, adj_nombre_norm string, org_clave string")
    r = {(f.adj_nif, f.adj_nombre): (f.metodo, f.clave) for f in asignar_empresa(df).collect()}
    assert r["A28006104", "UTE ITS-C"] == ("conjunta", "NOMBRE:UTE ITS C")
    assert r["A28006104", "UTE Ambuvital y SSG"] == ("conjunta", "U22916944")
    assert r["A28006104", "Obras Uno, S.A. - Caminos Dos, S.L."][0] == "conjunta"
    assert r["A28006104", "Aviones, S.A. - Aeros, S.A."] == ("nif", "A28006104")
    assert r["B82173451", "GETINGE GROUP SPAIN, S.L."] == ("nif_ajeno", "B82736471")
    assert r["A28003119", "MOEVE S.A."] == ("nif", "A28003119")          # cambió de nombre
    assert r["A00000000", "URBASER, S.A."] == ("solo_nombre", "NOMBRE:URBASER SA")
    assert r["A86868239", "Aceros del Norte SL"] == ("nif_ajeno", "NOMBRE:ACEROS DEL NORTE SL")
    assert r[None, "Stryker Iberia, S.L."] == ("nombre_unico", "B82173451")


def test_revisar_importe(spark):
    from contratos.oro import revisar_importe
    casos = [  # caso, procedimiento, tipo, objeto, importe, presupuesto, estimado
        ("normal", "1", "2", "x", 90.0, 100.0, 100.0),
        ("anual", "1", "2", "Recogida de residuos", 10.4e6, 0.88e6, 11.4e6),
        ("errata", "1", "2", "Seguros", 23e6, 45e3, 2.5e6),
        ("solo_estimado", "1", "2", "Harinas", 40e6, None, 0.9e6),
        ("subasta", "1", "8", "Venta de parcela", 8e6, 1e6, 1e6),
        ("sin_presupuesto", "1", "1", "Acuerdo marco", 3.4e9, 0.0, None),
        ("menor", "6", "2", "x", 14e3, 14e3, None),
        ("emergencia", "6", "3", "OBRA DE EMERGENCIA. Puente", 14e6, 15e6, 15e6),
        ("imposible", "6", "2", "Factura 1031 por 3.450,55 €", 3e6, 3e6, 3e6),
        ("listado", "6", "2", "Relación de contratos menores 1º trimestre", 40e3, 40e3, None),
    ]
    menor, motivo = revisar_importe()
    df = spark.createDataFrame([(*c, "menores" if c[1] == "6" else "perfiles") for c in casos],
                               "caso string, procedimiento string, tipo_contrato string, objeto string, importe_resultado_sin_iva double, "
                               "presupuesto_sin_iva double, importe_estimado double, fuente string")
    r = {f.caso: (f.menor, f.motivo) for f in df.select("caso", menor.alias("menor"), motivo.alias("motivo")).collect()}
    assert r == {"normal": (False, None), "anual": (False, None), "errata": (False, "supera_presupuesto"),
                 "solo_estimado": (False, "supera_presupuesto"), "subasta": (False, None), "sin_presupuesto": (False, "sin_presupuesto"),
                 "menor": (True, None), "emergencia": (True, None), "imposible": (True, "menor_imposible"),
                 "listado": (True, "listado_menores")}


def test_marcos_con_derivados(spark):
    from datetime import date
    from contratos.oro import marcos_con_derivados
    junio, luego = date(2024, 6, 13), date(2024, 9, 26)
    filas = [  # expediente, lote, órgano, NIF del órgano, ganador, sistema, cpv, título, fecha
        ("marco", "1", "Madrid", "P1", "A", "1", "45", "Obras", junio), ("marco", "1", "Madrid", "P1", "B", "1", "45", "Obras", junio),
        ("marco", "2", "Madrid", "P1", "C", "1", "45", "Obras", junio), ("basado", "0", "Madrid", "P1", "A", "3", "45", "Obras", luego),
        # Un contrato anterior al marco es de otro marco; y el de otro órgano, también.
        ("nuevo", "0", "Madrid", "P1", "A", "1", "45", "Obras", date(2025, 1, 1)), ("ajeno", "0", "Sevilla", "P2", "A", "1", "45", "Obras", date(2024, 1, 1)),
        # Lo firma otro departamento del mismo ayuntamiento, para el mismo tipo de compra.
        ("luces", "1", "Pleno de Málaga", "P3", "X", "1", "31", "Luces", junio), ("luces24", "0", "Distrito 6", "P3", "X", "3", "31", "Luces", luego),
        ("papel", "1", "Pleno de Málaga", "P3", "X", "1", "30", "Papel", junio),
        # No se declara como marco, pero lo dice el título.
        ("titulo", "1", "Pleno de Málaga", "P3", "X", "0", "31", "Acuerdo Marco para figuras 3D", junio),
        ("suelto", "1", "Pleno de Málaga", "P3", "X", "0", "31", "Figuras 3D", junio),
        ("pedido", "1", "Pleno de Málaga", "P3", "X", "0", "31", "Contrato basado en acuerdo marco", junio),
    ]
    df = spark.createDataFrame(filas, "id_entrada string, lote string, org_clave string, org_nif string, clave string, sistema string, "
                                      "cpv string, objeto string, fecha_adjudicacion date")
    assert sorted((f.id_entrada, f.lote) for f in marcos_con_derivados(df).collect()) == [("luces", "1"), ("marco", "1"), ("titulo", "1")]


def test_publicados_dos_veces(spark):
    from datetime import date
    from contratos.oro import publicados_dos_veces
    d, central = date(2026, 6, 29), "Dirección General de Racionalización y Centralización de la Contratación"
    filas = [  # id, expediente, órgano, nombre, ganador, importe, título, fecha, procedimiento
        ("central", "CEA1/2026", "C", central, "A", 7364512.37, "Licencias", d, "1"), ("comprador", "2026/862E", "M", "Ministerio", "A", 7364512.37, "Licencias", d, "1"),
        ("solo", "CEA2/2026", "C", central, "A", 555.55e3, "Licencias", d, "1"),
        ("redondo", "CEA3/2026", "C", central, "A", 100000.0, "Redes", d, "1"), ("otro", "9/2026", "M", "Ministerio", "A", 100000.0, "Coches", d, "1"),
        ("v1", "3879/2025", "S", "Ayuntamiento", "B", 2350000.0, "Obras", d, "1"), ("v2", "3879 / 2025", "S", "Ayuntamiento", "B", 2350000.0, "Obras", d, "1"),
        ("fase2", "3879/2025", "S", "Ayuntamiento", "B", 2350000.0, "Obras, fase 2", d, "1"),
        ("m1", "7/2025", "S", "Ayuntamiento", "B", 2000.0, "Curso", d, "6"), ("m2", "7/2025", "S", "Ayuntamiento", "B", 2000.0, "Curso", d, "6"),
    ]
    df = spark.createDataFrame([(*f, "0", "perfiles") for f in filas], "id_entrada string, expediente string, org_clave string, org_nombre string, clave string, "
                               "importe_resultado_sin_iva double, objeto string, fecha_adjudicacion date, procedimiento string, lote string, fuente string")
    assert sorted(f.id_entrada for f in publicados_dos_veces(df).collect()) == ["central", "v1"]
