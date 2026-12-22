"""Identificadores fiscales y nombres de empresa.

La misma empresa aparece escrita de muchas formas ("ACCIONA CONSTRUCCION SA",
"Acciona Construcción, S.A.", NIF con guiones, con prefijo ES…). Aquí se
normaliza el NIF, se comprueba su dígito de control y se reduce el nombre a
una forma comparable. La unión de empresas se hace después en plata.py.
"""
from __future__ import annotations

import difflib
import re
import unicodedata

_LETRAS_DNI = "TRWAGMYFPDXBNJZSQVHLCKE"
_LETRAS_CIF = "JABCDEFGHI"
# Letra inicial del CIF -> forma jurídica (Orden EHA/451/2008).
FORMA_CIF = {
    "A": "Sociedad anónima", "B": "Sociedad limitada", "C": "Sociedad colectiva",
    "D": "Sociedad comanditaria", "E": "Comunidad de bienes", "F": "Cooperativa",
    "G": "Asociación o fundación", "H": "Comunidad de propietarios", "J": "Sociedad civil",
    "N": "Entidad extranjera", "P": "Corporación local", "Q": "Organismo público",
    "R": "Congregación religiosa", "S": "Órgano de la Administración", "U": "Unión temporal de empresas",
    "V": "Otro tipo", "W": "Establecimiento permanente de entidad no residente",
}


def normalizar_nif(valor: str | None) -> str | None:
    if not valor:
        return None
    v = re.sub(r"[^0-9A-Za-z]", "", valor).upper()
    # Prefijo de país del NIF-IVA europeo (ESB12345678).
    if len(v) == 11 and v.startswith("ES"):
        v = v[2:]
    return v or None


def es_relleno(nif: str) -> bool:
    """NIF inventados para rellenar la casilla: A00000000, XXXXXXXXX,
    99999999R, 12345678Z… Algunos tienen el dígito de control correcto."""
    cuerpo = nif[1:-1] if len(nif) > 3 else nif
    cifras = re.sub(r"\D", "", nif)
    return len(set(cuerpo)) == 1 or len(cifras) < 2 or cifras.startswith("12345678")


def tipo_nif(nif: str | None) -> str:
    """'empresa', 'persona' (DNI o NIE), 'extranjero' o 'invalido'."""
    if not nif or es_relleno(nif):
        return "invalido"
    if re.fullmatch(r"\d{8}[A-Z]", nif):
        return "persona" if _LETRAS_DNI[int(nif[:8]) % 23] == nif[8] else "invalido"
    if re.fullmatch(r"[XYZ]\d{7}[A-Z]", nif):
        n = int(str("XYZ".index(nif[0])) + nif[1:8])
        return "persona" if _LETRAS_DNI[n % 23] == nif[8] else "invalido"
    if re.fullmatch(r"[ABCDEFGHJNPQRSUVW]\d{7}[0-9A-J]", nif):
        return "empresa" if _control_cif(nif) else "invalido"
    if re.fullmatch(r"[KLM]\d{7}[A-Z]", nif):
        return "persona"
    if re.fullmatch(r"[A-Z]{2}[0-9A-Z]{2,13}", nif):
        return "extranjero"
    return "invalido"


def _control_cif(cif: str) -> bool:
    digitos = cif[1:8]
    pares = sum(int(d) for d in digitos[1::2])
    impares = sum(sum(divmod(int(d) * 2, 10)) for d in digitos[0::2])
    control = (10 - (pares + impares) % 10) % 10
    letra, numero = _LETRAS_CIF[control], str(control)
    ultimo = cif[8]
    # Las entidades públicas y extranjeras llevan letra; las sociedades, número;
    # el resto admite ambas.
    if cif[0] in "NPQRSW":
        return ultimo == letra
    if cif[0] in "ABEH":
        return ultimo == numero
    return ultimo in (letra, numero)


_FORMAS = [
    (r"\bSOCIEDAD LIMITADA LABORAL\b|\bS ?L ?L\b", "SLL"),
    (r"\bSOCIEDAD LIMITADA UNIPERSONAL\b|\bS ?L ?U\b", "SLU"),
    (r"\bSOCIEDAD LIMITADA\b|\bS ?R ?L\b|\bS ?L\b", "SL"),
    (r"\bSOCIEDAD ANONIMA UNIPERSONAL\b|\bS ?A ?U\b", "SAU"),
    (r"\bSOCIEDAD ANONIMA\b|\bS ?A\b", "SA"),
    (r"\bSOCIEDAD COOPERATIVA\b|\bS ?COOP\b|\bSDAD COOP\b", "SCOOP"),
    (r"\bUNION TEMPORAL DE EMPRESAS\b|\bU ?T ?E\b", "UTE"),
    (r"\bCOMUNIDAD DE BIENES\b|\bC ?B\b", "CB"),
]


_SOLO_FORMA = {forma for _, forma in _FORMAS}
_FORMA_SOCIETARIA = r"\b(?:SLL|SLU|SL|SAU|SA|SCOOP|SLP|SAS|GMBH)\b"
_VACIAS = set("""DE DEL LA LAS LOS EL Y E I EN PARA CON SME ESPANA SPAIN IBERICA IBERIA SERVICIOS SERVEIS SERVICES GRUPO GROUP
SOCIEDAD EMPRESA COMPANIA CIA UNIPERSONAL SUCURSAL INTERNACIONAL SOLUCIONES GESTION CENTRO GENERAL GENERALES""".split()) | _SOLO_FORMA


def normalizar_nombre(nombre: str | None) -> str | None:
    """Mayúsculas, sin tildes ni puntuación y con la forma jurídica abreviada."""
    if not nombre:
        return None
    n = unicodedata.normalize("NFKD", nombre)
    n = "".join(c for c in n if not unicodedata.combining(c)).upper()
    n = re.sub(r"[^\w\s]", " ", n.replace(".", ""))
    n = re.sub(r"\s+", " ", n).strip()
    for patron, forma in _FORMAS:
        n = re.sub(patron, forma, n)
    n = re.sub(r"\s+", " ", n).strip()
    # "S.A." o "Sociedad Limitada" a secas no identifican a nadie.
    return None if n in _SOLO_FORMA else n or None


def es_ute(nif: str | None, nombre: str | None) -> bool:
    if nif and nif.startswith("U") and tipo_nif(nif) == "empresa":
        return True
    n = normalizar_nombre(nombre) or ""
    return n.startswith("UTE ") or n.endswith(" UTE") or " UTE " in n


def _propias(nombre: str) -> set[str]:
    """Palabras que distinguen a una empresa de otra."""
    return {p for p in nombre.split() if len(p) > 2 and p not in _VACIAS}


def es_conjunta(nombre: str | None) -> bool:
    """El nombre es de una UTE o el de varias empresas a la vez: "URBASER, S.A.
    - VALORIZA, S.A.". Lo que va entre paréntesis suele ser un nombre comercial
    y "antes X, S.L.", un nombre antiguo: no son otra empresa."""
    if es_ute(None, nombre):
        return True
    nombre = re.sub(r"\(.*?(\)|$)", " ", nombre or "")
    if re.search(r"\b(antes|antigu[ao]|anteriormente|extinguida|denominada|absorbida|fusionada|formerly)\b", nombre, re.I):
        return False
    trozos = [_propias(t) for t in re.split(_FORMA_SOCIETARIA, normalizar_nombre(nombre) or "")]
    formas = len(trozos) - 1
    con_nombre = [t for t in trozos[:-1] if t]
    return formas >= 2 and len(con_nombre) >= 2 and not (con_nombre[0] & con_nombre[1])


def nombres_parecidos(a: str | None, b: str | None) -> bool:
    """Si dos nombres normalizados pueden ser de la misma empresa: comparten una
    palabra propia, uno son las siglas del otro o se escriben casi igual."""
    if not a or not b:
        return True
    if _propias(a) & _propias(b):
        return True
    juntos = [re.sub(_FORMA_SOCIETARIA + r"| ", "", n) for n in (a, b)]
    siglas = ["".join(p[0] for p in re.sub(_FORMA_SOCIETARIA, "", n).split() if p not in ("DE", "DEL", "LA", "Y", "E")) for n in (a, b)]
    if juntos[0] in siglas[1:] or juntos[1] in siglas[:1]:
        return True
    return difflib.SequenceMatcher(None, *juntos).ratio() > 0.6


# Nombres de pila frecuentes: sirven para reconocer a un autónomo que se
# publicó sin NIF ("CARLOS DE MIGUEL PINTO") y anonimizarlo igual que a los
# que sí lo traen.
_NOMBRES_PILA = set("""
ADRIAN AGUSTIN ALBERTO ALEJANDRO ALFONSO ALFREDO ALICIA ALVARO AMPARO ANA ANDREA ANDRES ANGEL ANGELA ANGELES
ANTONIA ANTONIO ARTURO AURORA BEATRIZ BEGOÑA BEGONA BELEN BERNARDO BLANCA CARLOS CARMEN CAROLINA CELIA CESAR
CONCEPCION CONSUELO CRISTIAN CRISTINA DANIEL DAVID DIANA DIEGO DOLORES EDUARDO ELENA ELISA EMILIO ENRIQUE ESTHER
EVA FATIMA FELIPE FERNANDO FRANCISCA FRANCISCO GABRIEL GERARDO GLORIA GONZALO GREGORIO GUILLERMO HECTOR HUGO IGNACIO
INES INMACULADA IRENE ISABEL ISMAEL IVAN JAIME JAVIER JESUS JOAN JOAQUIN JORDI JORGE JOSE JOSEFA JOSEP JUAN JUANA
JULIA JULIAN JULIO LAURA LEONOR LORENA LORENZO LOURDES LUCIA LUIS LUISA MANUEL MANUELA MAR MARC MARCOS MARGARITA
MARIA MARIANO MARINA MARIO MARTA MARTIN MATEO MERCEDES MIGUEL MIREIA MONICA MONTSERRAT NATALIA NICOLAS NOELIA NURIA
OSCAR PABLO PALOMA PATRICIA PAULA PEDRO PILAR RAFAEL RAMON RAQUEL RAUL REBECA RICARDO ROBERTO ROCIO RODRIGO ROSA
ROSARIO RUBEN SALVADOR SAMUEL SANDRA SANTIAGO SARA SERGIO SILVIA SONIA SUSANA TERESA TOMAS VALENTIN VERONICA
VICENTE VICTOR VICTORIA XAVIER YOLANDA
""".split())
_PALABRAS_DE_EMPRESA = set("""
SL SLU SLL SA SAU SCOOP UTE CB SC ASOCIACION FUNDACION AYUNTAMIENTO CONSORCIO COOPERATIVA GRUPO SERVICIOS
CONSTRUCCIONES INGENIERIA HERMANOS HIJOS CIA COMPAÑIA COMPANIA SOCIEDAD EMPRESA CLUB CENTRO UNIVERSIDAD COLEGIO
SLP SLPU SAP SAL SLL SSL COOP LTD LIMITED INC LLC GMBH AG BV NV SRL SPA SAS SARL PLC COMPANY CORP LDA ASOCIADOS ASSOCIATS
ARQUITECTOS ARQUITECTO ARQUITECTES ARQUITECTURA ARCHITECTURE ARQUITECTURE ESTUDIO STUDIO ESTUDI ABOGADOS ADVOCATS ASESORES
ESTRUCTURAS TRANSPORTES AUTOCARES EXCAVACIONES TALLERES SUMINISTROS OBRAS SEGURIDAD FARMACIA CLINICA HOTEL VIAJES
AUTOBUSES EDITORIAL PRODUCCIONES INSTALACIONES INFANTIL ESCUELA INSTITUTO HOSPITAL FUNDACIO HERENCIA HEREDEROS SPORT
""".split())


_DNI = re.compile(r"(?<![\w/])([XYZ]\d{7}|\d{8}|\d{2}\.\d{3}\.\d{3})-?([A-HJ-NP-TV-Z])(?!\w)", re.I)


def _es_dni(m: re.Match) -> bool:
    numero = m[1].upper().replace(".", "")
    return _LETRAS_DNI[int(numero.translate(str.maketrans("XYZ", "012"))) % 23] == m[2].upper()


def sin_dni(texto: str | None) -> str | None:
    """Quita de un texto libre los DNI y NIE con la letra correcta."""
    return texto and _DNI.sub(lambda m: "(omitido)" if _es_dni(m) else m[0], texto)


def _nombre_de_persona(texto: str) -> bool:
    n = normalizar_nombre(texto)
    palabras = n.split() if n else []
    if not 2 <= len(palabras) <= 5 or any(p in _PALABRAS_DE_EMPRESA or not p.isalpha() for p in palabras):
        return False
    return palabras[0] in _NOMBRES_PILA


def parece_persona(nombre: str | None) -> bool:
    """Nombre de una persona física: de 2 a 5 palabras, sin forma jurídica ni
    palabras de empresa, y que empieza por un nombre de pila frecuente.
    También los que llevan un DNI escrito y los de varias personas juntas."""
    if not nombre:
        return False
    if any(_es_dni(m) for m in _DNI.finditer(nombre)) or _nombre_de_persona(nombre):
        return True
    partes = [p for p in re.split(r"\s*(?:[;,/+]| - |\by\b|\be\b|\bi\b)\s*", nombre, flags=re.I) if p]
    if len(partes) == 2 and "," in nombre and " " not in partes[1].strip():      # "Pérez López, Juan"
        return _nombre_de_persona(f"{partes[1]} {partes[0]}")
    return len(partes) > 1 and all(_nombre_de_persona(p) for p in partes)
