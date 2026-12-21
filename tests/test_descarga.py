from datetime import date

from contratos.descarga import periodos, tamaño_por_etag


def test_años_cerrados_y_meses_del_año_en_curso():
    assert periodos(2024, date(2026, 3, 15)) == ["2024", "2025", "202601", "202602"]


def test_en_enero_no_hay_meses_del_año_en_curso():
    assert periodos(2025, date(2026, 1, 10)) == ["2025"]


def test_tamaño_en_el_etag_de_apache():
    assert tamaño_por_etag('"b709e72-6618b67adf4bb"') == 0xB709E72
    assert tamaño_por_etag("W/raro") is None
    assert tamaño_por_etag(None) is None
