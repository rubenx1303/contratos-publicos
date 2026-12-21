"""Punto de entrada: python -m contratos <paso> [opciones]."""
from __future__ import annotations

import argparse
import sys
import time


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="contratos", description=__doc__)
    sub = p.add_subparsers(dest="paso", required=True)

    d = sub.add_parser("descargar", help="baja los ZIP nuevos o cambiados")
    d.add_argument("--fuente", action="append", help="perfiles, agregadas o menores")
    d.add_argument("--desde", type=int, help="primer año")

    b = sub.add_parser("bronce", help="ZIP -> tabla Delta de entradas en bruto")
    b.add_argument("--fuente", action="append")

    sub.add_parser("plata", help="interpreta el XML, depura y une empresas")
    sub.add_parser("oro", help="modelo en estrella e indicadores")
    sub.add_parser("calidad", help="comprobaciones de calidad de datos")
    sub.add_parser("exportar", help="indicadores pequeños en JSON para la web")
    sub.add_parser("todo", help="bronce, plata, oro, calidad y exportar")
    sub.add_parser("tests", help="pruebas unitarias")
    sub.add_parser("semillas", help="vuelve a bajar las listas de códigos oficiales")
    q = sub.add_parser("sql", help="consulta las tablas del lago (bronce_entradas, plata_empresas…)")
    q.add_argument("consulta")
    q.add_argument("-n", type=int, default=30)

    a = p.parse_args(argv)
    t = time.time()

    if a.paso == "descargar":
        from .descarga import descargar
        descargar(a.fuente, a.desde)
    elif a.paso == "tests":
        import pytest
        return pytest.main(["-q", "tests"])
    elif a.paso == "semillas":
        from .semillas import generar
        generar()
    elif a.paso == "sql":
        from . import config, spark
        sesion = spark.sesion()
        for capa in (config.BRONCE, config.PLATA, config.ORO, config.CALIDAD):
            for log in capa.glob("*/_delta_log"):
                if spark.existe(capa, log.parent.name):
                    sesion.read.format("delta").load(str(log.parent)).createOrReplaceTempView(
                        f"{capa.name}_{log.parent.name}")
        sesion.sql(a.consulta).show(a.n, truncate=80)
    else:
        from . import spark
        sesion = spark.sesion()
        pasos = ["bronce", "plata", "oro", "calidad", "exportar"] if a.paso == "todo" else [a.paso]
        for paso in pasos:
            print(f"== {paso}")
            modulo = __import__(f"contratos.{paso}", fromlist=["ejecutar"])
            if paso == "bronce":
                modulo.ejecutar(sesion, getattr(a, "fuente", None))
            else:
                modulo.ejecutar(sesion)
    print(f"Hecho en {time.time() - t:,.0f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
