import pytest

from contratos.nif import es_ute, normalizar_nif, normalizar_nombre, tipo_nif


@pytest.mark.parametrize("entrada, esperado", [
    ("B-96584131", "B96584131"),
    (" b96.584.131 ", "B96584131"),
    ("ESB96584131", "B96584131"),
    ("", None),
    (None, None),
])
def test_normalizar_nif(entrada, esperado):
    assert normalizar_nif(entrada) == esperado


@pytest.mark.parametrize("nif, tipo", [
    ("B96584131", "empresa"),      # sociedad limitada, dígito de control numérico
    ("A47082185", "empresa"),      # sociedad anónima
    ("P4611200I", "empresa"),      # ayuntamiento, control con letra
    ("S4711001J", "empresa"),      # órgano de la Administración
    ("B96584132", "invalido"),     # dígito de control mal
    ("87654321X", "persona"),      # DNI válido
    ("12345678A", "invalido"),     # letra del DNI mal
    ("X1234567L", "persona"),      # NIE válido
    ("PT500000000", "extranjero"),
    ("123", "invalido"),
    (None, "invalido"),
])
def test_tipo_nif(nif, tipo):
    assert tipo_nif(nif) == tipo


@pytest.mark.parametrize("a, b", [
    ("CONSULTORA VALENCIANA D'ENGINYERIA, S.L.", "Consultora Valenciana d'Enginyeria SL"),
    ("Acciona Construcción, S.A.", "ACCIONA CONSTRUCCION SOCIEDAD ANONIMA"),
    ("Talleres Pérez S.L.U.", "TALLERES PEREZ SLU"),
    ("Obras y Servicios, Sociedad Limitada", "OBRAS Y SERVICIOS S.L."),
])
def test_variantes_del_mismo_nombre_coinciden(a, b):
    assert normalizar_nombre(a) == normalizar_nombre(b)


def test_nombres_distintos_no_coinciden():
    assert normalizar_nombre("Construcciones Sastre SA") != normalizar_nombre("Construcciones Sastre SL")


@pytest.mark.parametrize("nif, nombre, ute", [
    ("U12345678", None, False),               # control mal: no basta con la U
    (None, "UTE Vías y Construcciones - Lantania", True),
    (None, "Unión Temporal de Empresas Puerto Norte", True),
    ("A47082185", "Construcciones Hermanos Sastre, S.A.", False),
])
def test_es_ute(nif, nombre, ute):
    assert es_ute(nif, nombre) is ute


@pytest.mark.parametrize("nombre, persona", [
    ("CARLOS DE MIGUEL PINTO", True),
    ("María José García López", True),
    ("DESDE LEON AL MUNDO", False),
    ("CARLOS PEREZ SL", False),
    ("JOSE MARTINEZ E HIJOS", False),
    ("Talleres Pérez", False),
    ("Antonio Arbelo Arquitectos, S.L.P.", False),
    ("Martin Baker Aircraft Company Ltd", False),
    ("UTE ACCIONA - FERROVIAL", False),
    ("PEREZ LOPEZ, NATALIA", True),
    ("Manuel Pérez Sanz y Ana Ruiz Gil", True),
    ("Obrador Pérez, DNI 12345678Z", True),
    ("12345678Z", True),
    (None, False),
])
def test_parece_persona(nombre, persona):
    from contratos.nif import parece_persona
    assert parece_persona(nombre) is persona


def test_sin_dni():
    from contratos.nif import sin_dni
    assert sin_dni("Escultura de Ana Ruiz, DNI 12345678Z, en Calp") == "Escultura de Ana Ruiz, DNI (omitido), en Calp"
    assert sin_dni("Piezas 82726015 y 12345678A") == "Piezas 82726015 y 12345678A"   # sin letra o con letra falsa
    assert sin_dni(None) is None


def test_nif_de_relleno():
    from contratos import nif
    for n in ("A00000000", "B00000000", "U00000000", "XXXXXXXXX", "00000000T", "99999999R", "12345678Z", "NODISPONIBLE"):
        assert nif.tipo_nif(n) == "invalido", n
    for n, tipo in (("A28006104", "empresa"), ("W0010878G", "empresa"), ("DE811128135", "extranjero")):
        assert nif.tipo_nif(n) == tipo


def test_nombre_solo_forma_juridica():
    from contratos import nif
    assert nif.normalizar_nombre("S.A.") is None
    assert nif.normalizar_nombre("Sociedad Limitada") is None
    assert nif.normalizar_nombre("ABB, S.A.") == "ABB SA"


def test_es_conjunta():
    from contratos import nif
    for n in ("UTE ITS-C", "URBASER, S.A. - VALORIZA SERVICIOS MEDIOAMBIENTALES, S.A.", "Obras Uno SL y Caminos Dos SAU",
              "TOROS PALTOREO, S.L.-SIMON CASAS PRODUCTION, S.A.S."):
        assert nif.es_conjunta(n), n
    for n in ("Airbus Defence and Space, S.A.", "Eulen, S.A. Eulen Centro Especial de Empleo, S.A.", "Telefónica de España, S.A.U.", None,
              "MERCK LIFE SCIENCE S.L.U. (ANTES SIGMA-ALDRICH QUIMICA, S.L.", "WERFEN ESPAÑA, S.A.U. - ANTIGUA IZASA, S. A.",
              "CAJA DE SEGUROS REUNIDOS COMPAÑÍA DE SEGUROS Y REASEGUROS S.A (CASER SA)"):
        assert not nif.es_conjunta(n), n


def test_nombres_parecidos():
    from contratos import nif
    p = lambda a, b: nif.nombres_parecidos(nif.normalizar_nombre(a), nif.normalizar_nombre(b))
    assert p("BBVA", "Banco Bilbao Vizcaya Argentaria, S.A.")
    assert p("Telefonica Soluciones SAU", "TELEFÓNICA SOLUCIONES DE INFORMÁTICA")
    assert not p("GETINGE GROUP SPAIN, S.L.U", "STRYKER IBERIA SL")
    assert not p("GLAXOSMITHKLINE, S.A.", "Merck Sharp & Dohme de España, S.A.")
