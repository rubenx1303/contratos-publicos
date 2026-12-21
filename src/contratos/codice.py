"""Lectura de una entrada ATOM con un expediente en formato CODICE.

Funciones puras, sin Spark, para poder probarlas con pytest. Spark las
reparte entre los núcleos en plata.py.

Las entradas llegan de bronce tal cual estaban en el fichero, sin las
declaraciones de espacios de nombres (estaban en el <feed>). En vez de
volver a declararlos, se quitan los prefijos (cbc:, cac:, cac-place-ext:…):
ningún nombre de etiqueta que se usa aquí choca al quitarlos, y así el
lector no depende de la versión de CODICE con que se publicó cada año.
"""
from __future__ import annotations

import re
import xml.etree.ElementTree as ET

_PREFIJO_ETIQUETA = re.compile(r"<(/?)[A-Za-z_][\w.-]*:")
_PREFIJO_ATRIBUTO = re.compile(r"(\s)[A-Za-z_][\w.-]*:([A-Za-z_][\w.-]*=)")


def sin_prefijos(xml: str) -> str:
    return _PREFIJO_ATRIBUTO.sub(r"\1\2", _PREFIJO_ETIQUETA.sub(r"<\1", xml))


def _texto(nodo: ET.Element | None, ruta: str) -> str | None:
    if nodo is None:
        return None
    t = nodo.findtext(ruta)
    t = t.strip() if t else None
    return t or None


def _numero(t: str | None) -> float | None:
    if t is None:
        return None
    try:
        return float(t.replace(",", "."))
    except ValueError:
        return None


def _entero(t: str | None) -> int | None:
    n = _numero(t)
    return int(n) if n is not None and n == n and abs(n) < 2**31 else None


def _booleano(t: str | None) -> bool | None:
    return None if t is None else t.lower() == "true"


def _identificadores(parte: ET.Element | None) -> dict[str, str]:
    """{esquema: valor} de los PartyIdentification (NIF, DIR3, ID_PLATAFORMA…)."""
    if parte is None:
        return {}
    ids = {}
    for pid in parte.findall("PartyIdentification"):
        nodo = pid.find("ID")
        if nodo is not None and nodo.text and nodo.text.strip():
            ids.setdefault(nodo.get("schemeName") or "", nodo.text.strip())
    return ids


def _jerarquia(organo: ET.Element) -> list[str]:
    """Cadena de ParentLocatedParty, de lo más general a lo más concreto."""
    niveles = []
    nodo = organo.find("ParentLocatedParty")
    while nodo is not None:
        nombre = _texto(nodo, "PartyName/Name")
        if nombre:
            niveles.append(nombre)
        nodo = nodo.find("ParentLocatedParty")
    return niveles[::-1]


def _cpvs(proyecto: ET.Element | None) -> list[str]:
    if proyecto is None:
        return []
    return [c.text.strip() for c in proyecto.iterfind("RequiredCommodityClassification/ItemClassificationCode")
            if c.text and c.text.strip()]


def _resultado(r: ET.Element) -> dict:
    total = r.find("AwardedTenderedProject/LegalMonetaryTotal")
    adjudicatarios = []
    for w in r.findall("WinningParty"):
        ids = _identificadores(w)
        esquema, ident = next(iter(ids.items()), (None, None))
        adjudicatarios.append({
            "id": ident,
            "esquema": esquema,
            "nombre": _texto(w, "PartyName/Name"),
            "nuts": _texto(w, "PhysicalLocation/CountrySubentityCode"),
        })
    return {
        "lote": _texto(r, "AwardedTenderedProject/ProcurementProjectLotID"),
        "resultado": _texto(r, "ResultCode"),
        "fecha_adjudicacion": _texto(r, "AwardDate"),
        "ofertas": _entero(_texto(r, "ReceivedTenderQuantity")),
        "ofertas_pyme": _entero(_texto(r, "SMEsReceivedTenderQuantity")),
        "oferta_minima": _numero(_texto(r, "LowerTenderAmount")),
        "oferta_maxima": _numero(_texto(r, "HigherTenderAmount")),
        "ofertas_anormales": _booleano(_texto(r, "AbnormallyLowTendersIndicator")),
        "adjudicatario_pyme": _booleano(_texto(r, "SMEAwardedIndicator")),
        "contrato": _texto(r, "Contract/ID"),
        "fecha_formalizacion": _texto(r, "Contract/IssueDate"),
        "importe_sin_iva": _numero(_texto(total, "TaxExclusiveAmount")),
        "importe_con_iva": _numero(_texto(total, "PayableAmount")),
        "adjudicatarios": adjudicatarios,
    }


def leer_entrada(xml: str) -> dict:
    """Convierte el XML de una <entry> en un diccionario plano con listas anidadas."""
    e = ET.fromstring(sin_prefijos(xml))
    c = e.find("ContractFolderStatus")
    if c is None:
        c = ET.Element("vacio")
    organo = c.find("LocatedContractingParty")
    if organo is None:
        organo = ET.Element("vacio")
    parte = organo.find("Party")
    ids = _identificadores(parte)
    proyecto = c.find("ProcurementProject")
    presupuesto = proyecto.find("BudgetAmount") if proyecto is not None else None
    proceso = c.find("TenderingProcess")
    duracion = proyecto.find("PlannedPeriod/DurationMeasure") if proyecto is not None else None

    avisos = [(_texto(v, "NoticeTypeCode"), _texto(v, "AdditionalPublicationStatus/AdditionalPublicationDocumentReference/IssueDate"))
              for v in c.findall("ValidNoticeInfo")]
    fechas = sorted(f for _, f in avisos if f)
    anuncio = sorted(f for t, f in avisos if f and t == "DOC_CN")
    enlace = e.find("{http://www.w3.org/2005/Atom}link")
    if enlace is None:
        enlace = e.find("link")

    lotes = []
    for lote in c.findall("ProcurementProjectLot"):
        p = lote.find("ProcurementProject")
        b = p.find("BudgetAmount") if p is not None else None
        lotes.append({
            "lote": _texto(lote, "ID"),
            "objeto": _texto(p, "Name"),
            "importe_sin_iva": _numero(_texto(b, "TaxExclusiveAmount")),
            "importe_con_iva": _numero(_texto(b, "TotalAmount")),
            "cpvs": _cpvs(p),
            "nuts": _texto(p, "RealizedLocation/CountrySubentityCode"),
        })

    return {
        "id_entrada": _texto(e, "id"),
        "actualizado": _texto(e, "updated"),
        "enlace": enlace.get("href") if enlace is not None else None,
        "expediente": _texto(c, "ContractFolderID"),
        "estado": _texto(c, "ContractFolderStatusCode"),
        "org_id": ids.get("ID_PLATAFORMA"),
        "org_nif": ids.get("NIF"),
        "org_dir3": ids.get("DIR3"),
        "org_nombre": _texto(parte, "PartyName/Name"),
        "org_tipo": _texto(organo, "ContractingPartyTypeCode"),
        "org_actividad": _texto(organo, "ActivityCode"),
        "org_ciudad": _texto(parte, "PostalAddress/CityName"),
        "org_cp": _texto(parte, "PostalAddress/PostalZone"),
        "org_jerarquia": _jerarquia(organo),
        "objeto": _texto(proyecto, "Name"),
        "tipo_contrato": _texto(proyecto, "TypeCode"),
        "subtipo": _texto(proyecto, "SubTypeCode"),
        "importe_estimado": _numero(_texto(presupuesto, "EstimatedOverallContractAmount")),
        "importe_sin_iva": _numero(_texto(presupuesto, "TaxExclusiveAmount")),
        "importe_con_iva": _numero(_texto(presupuesto, "TotalAmount")),
        "cpvs": _cpvs(proyecto),
        "nuts": _texto(proyecto, "RealizedLocation/CountrySubentityCode"),
        "duracion": _numero(duracion.text) if duracion is not None and duracion.text else None,
        "duracion_unidad": duracion.get("unitCode") if duracion is not None else None,
        "procedimiento": _texto(proceso, "ProcedureCode"),
        "urgencia": _texto(proceso, "UrgencyCode"),
        "sistema": _texto(proceso, "ContractingSystemCode"),
        "presentacion": _texto(proceso, "SubmissionMethodCode"),
        "sara": _booleano(_texto(proceso, "OverThresholdIndicator")),
        "fecha_limite": _texto(proceso, "TenderSubmissionDeadlinePeriod/EndDate"),
        "financiacion": _texto(c, "TenderingTerms/FundingProgramCode"),
        "fecha_publicacion": fechas[0] if fechas else None,
        "fecha_anuncio": anuncio[0] if anuncio else None,
        "lotes": lotes,
        "resultados": [_resultado(r) for r in c.findall("TenderResult")],
    }
