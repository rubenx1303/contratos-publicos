"""Descarga incremental de los ZIP de la Plataforma de Contratación.

Cada ZIP se guarda tal cual en CRUDO/<fuente>/<periodo>.zip y se apunta en
CRUDO/manifiesto.json con su ETag. Al repetir la descarga solo se baja lo que
es nuevo o ha cambiado: si el servidor devuelve el mismo ETag, se corta la
conexión antes de leer el cuerpo.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path

from . import config

AGENTE = "Mozilla/5.0 (X11; Linux x86_64) contratos-publicos/1.0"
BLOQUE = 1 << 20


def periodos(desde: int, hoy: date | None = None) -> list[str]:
    """Años cerrados como 'AAAA' y meses cerrados del año en curso como 'AAAAMM'."""
    hoy = hoy or date.today()
    años = [str(a) for a in range(desde, hoy.year)]
    meses = [f"{hoy.year}{m:02d}" for m in range(1, hoy.month)]
    return años + meses


def tamaño_por_etag(etag: str | None) -> int | None:
    """Apache pone el tamaño en hexadecimal al principio del ETag: "b709e72-6618…"."""
    if not etag:
        return None
    try:
        return int(etag.strip('"').split("-")[0], 16)
    except ValueError:
        return None


def _manifiesto() -> dict:
    ruta = config.CRUDO / "manifiesto.json"
    return json.loads(ruta.read_text("utf-8")) if ruta.exists() else {}


def _guardar_manifiesto(m: dict) -> None:
    ruta = config.CRUDO / "manifiesto.json"
    tmp = ruta.with_suffix(".tmp")
    tmp.write_text(json.dumps(m, indent=1, sort_keys=True, ensure_ascii=False), "utf-8")
    tmp.replace(ruta)


def _bajar(url: str, destino: Path, etag_previo: str | None) -> dict | None:
    """Descarga url en destino. None si no existe; {'sin_cambios': True} si el ETag coincide."""
    peticion = urllib.request.Request(url, headers={"User-Agent": AGENTE})
    for intento in range(4):
        try:
            with urllib.request.urlopen(peticion, timeout=60) as r:
                etag = r.headers.get("ETag")
                if etag and etag == etag_previo and destino.exists():
                    return {"sin_cambios": True}
                parcial = destino.with_suffix(".part")
                destino.parent.mkdir(parents=True, exist_ok=True)
                n = 0
                with open(parcial, "wb") as f:
                    while bloque := r.read(BLOQUE):
                        f.write(bloque)
                        n += len(bloque)
                esperado = tamaño_por_etag(etag)
                if esperado is not None and esperado != n:
                    parcial.unlink()
                    raise IOError(f"descarga incompleta: {n} de {esperado} bytes")
                parcial.replace(destino)
                return {
                    "etag": etag,
                    "bytes": n,
                    "modificado": r.headers.get("Last-Modified"),
                    "descargado": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                }
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            error = e
        except (urllib.error.URLError, IOError, TimeoutError, ConnectionError) as e:
            error = e
        espera = 10 * 2**intento
        print(f"    reintento en {espera} s ({error})")
        time.sleep(espera)
    raise RuntimeError(f"no se pudo descargar {url}: {error}")


def descargar(fuentes: list[str] | None = None, desde: int | None = None) -> None:
    manifiesto = _manifiesto()
    for fuente in fuentes or list(config.FUENTES):
        plantilla = config.FUENTES[fuente]["ruta"]
        pendientes = periodos(desde or config.DESDE)
        while pendientes:
            periodo = pendientes.pop(0)
            clave = f"{fuente}/{periodo}"
            url = f"{config.BASE}/{plantilla.format(periodo=periodo)}"
            destino = config.CRUDO / fuente / f"{periodo}.zip"
            t = time.time()
            r = _bajar(url, destino, manifiesto.get(clave, {}).get("etag"))
            if r is None:
                # Recién cerrado el año puede que aún no exista el ZIP anual:
                # se baja mes a mes.
                if len(periodo) == 4:
                    print(f"  {clave}: no hay ZIP anual, se bajan sus meses")
                    pendientes[:0] = [f"{periodo}{m:02d}" for m in range(1, 13)]
                else:
                    print(f"  {clave}: no publicado")
                continue
            if r.get("sin_cambios"):
                print(f"  {clave}: sin cambios")
                continue
            manifiesto[clave] = r
            _guardar_manifiesto(manifiesto)
            mb = r["bytes"] / 1e6
            print(f"  {clave}: {mb:,.0f} MB en {time.time() - t:,.0f} s")
