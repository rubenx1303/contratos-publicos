// Consulta de contratos: entiende la pregunta con reglas, busca en los datos y
// contesta con frases. Sin servidor ni servicios externos: corre en un "worker"
// del navegador, para no bloquear la página, con un fichero que se baja una vez.
const normal = s => s.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase().replace(/[^a-z0-9]+/g, " ").trim();

// Palabras que la gente escribe al preguntar pero que no describen el contrato.
const VACIAS = new Set(("a al algo alguna alguno ahora ante aparece aparecen buscar busca cada con contrato contratos contratado cosas cual cuales "
  + "cuando cuanta cuantas cuanto cuantos dame de del dime desde dinero donde el ella ellos en encuentra ensename entre era es esa esas ese eso esos "
  + "esta estan este esto fue fueron ha hace hacen haces han hasta hay he hola la las le les lista lo los mas me mejor mostrar muestra muestrame "
  + "muy necesito no nos o otra otro para pero por porque publico publica publicos publicas puede puedes que quien quienes quiero relacionado "
  + "relacionados saber se ser si sin sobre solo son su sus tambien tema tiene tienen tipo todo todos total un una unas uno unos ver y ya "
  + "ano anos euro euros eur importe precio coste cuesta costo cuestan millon millones "
  // Verbos y nombres de la pregunta: dicen qué se pregunta, no de qué contrato.
  + "trabaja trabajan trabajado gana ganan ganado ganar gano ganaron lleva llevan llevado recibe reciben cobra cobran gasta gastan gastado gasto gastos gastar paga pagan pagado "
  + "adjudica adjudican adjudicado adjudicados adjudicada adjudicadas adjudico adjudicacion adjudicaciones adjudicar adjudicatario adjudicatarios "
  + "autoriza autorizado autorizo compra compran comprado compras contrata contratan encarga encargo firma firmo empresa empresas proveedor proveedores "
  + "organismo organismos organo organos administracion grande grandes caro caros mayor mayores alto oferta ofertas").split(" "));

// Otras formas de decir lo mismo en los datos, también en catalán y gallego.
const EQUIVALE = {
  limpieza: ["neteja", "limpeza"], basura: ["residuo", "residus", "basuras"], colegio: ["escola", "escuela", "ceip", "instituto"],
  coche: ["vehiculo", "vehicle", "turismo"], ordenador: ["informatic", "portatil"], medicina: ["medicament", "farmac"],
  medicamento: ["medicament", "farmac"], obra: ["obres"], carretera: ["carreter", "autovia", "autopista"], comedor: ["menjador"],
  luz: ["electric", "alumbrado", "enllumenat"], luce: ["ilumin", "alumbra", "llum", "enllumen"], iluminacion: ["ilumin", "alumbra", "luces", "llum", "enllumen"],
  alumbrado: ["alumbra", "ilumin", "luces", "llum", "enllumen"], navidad: ["navid", "nadal"], electricidad: ["electric"], seguridad: ["seguretat", "vigilancia"],
  tanque: ["carro de combate", "carros de combate", "blindado"], arma: ["armamento", "municion", "misil"], tren: ["ferroviari", "ferrocarril"],
  jardin: ["jardiner", "zonas verdes", "zones verdes"], agua: ["aigua", "auga"], transporte: ["transport"], ambulancia: ["transporte sanitario", "ambulanci"],
};

// "más de 2 millones", "menos de 300.000 €", "2025", "una sola oferta"…
function interpretar(texto) {
  let t = " " + texto.toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "") + " ";
  const f = { min: null, max: null, años: [], una: false, palabras: [] };
  const importe = (n, u) => {
    // 1.500.000 y 1.5: el punto es de miles solo si le siguen tres cifras.
    const v = parseFloat(n.replace(/\.(?=\d{3}(\D|$))/g, "").replace(",", "."));
    return v * (/^mil\s+mill/.test(u || "") ? 1e9 : /^mill/.test(u || "") || /^m(€|\b)/.test(u || "") ? 1e6 : /^mil/.test(u || "") ? 1e3 : 1);
  };
  const cantidad = "(\\d[\\d.,]*)\\s*(mil\\s+mill\\w*|mill\\w*|mil\\b|m€|m\\b)?\\s*(?:de\\s+)?(?:euros|eur\\b|€)?";
  t = t.replace(new RegExp(`entre\\s+${cantidad}\\s+y\\s+${cantidad}`), (_, a, ua, b, ub) => {
    // "entre 1 y 2 millones": la unidad vale para los dos si el primero es pequeño.
    const x = importe(a, ua || (importe(a) < 1000 ? ub : "")), y = importe(b, ub);
    if (x < 3000 && y < 3000) { for (let i = x; i <= y; i++) f.años.push(i); } else { f.min = x; f.max = y; }
    return " ";
  });
  t = t.replace(/desde\s+(20[2-3]\d)\b(?![.,]?\d)/g, (_, a) => {
    for (let i = +a; i <= new Date().getFullYear(); i++) f.años.push(i);
    return " ";
  });
  t = t.replace(new RegExp(`(mas de|mayor(?:es)? de|superior(?:es)? a|desde|>)\\s*${cantidad}`, "g"), (m, _, n, u) => {
    if (!u && /^20\d\d$/.test(n)) return m;
    f.min = importe(n, u); return " ";
  });
  t = t.replace(new RegExp(`(menos de|menor(?:es)? de|inferior(?:es)? a|hasta|<)\\s*${cantidad}`, "g"), (m, _, n, u) => {
    if (!u && /^20\d\d$/.test(n)) return m;
    f.max = importe(n, u); return " ";
  });
  t = t.replace(/(con )?(una (sola|unica) oferta|un solo ofertante|sin competencia)/g, () => { f.una = true; return " "; });
  t = t.replace(/\b(20[2-3]\d)\b/g, (_, a) => { f.años.push(+a); return " "; });
  for (const p of texto.split(/[^\p{L}\p{N}]+/u)) if (p) COMO.set(raiz(normal(p)), p.toLowerCase());
  f.palabras = [...new Set(normal(t).split(" ").filter(p => p.length > 1 && !VACIAS.has(p)))]
    // Singular y plural: "hospitales" encuentra "hospital", y "obras", "obra".
    .map(raiz);
  return f;
}

// Qué quiere saber: quién gana, quién adjudica, cuánto, cuál es el mayor…
function intencion(texto) {
  const t = normal(texto);
  if (/\b(mas (grande|caro|alto|importante)|mayor(es)? contratos?|contratos? mayor)/.test(t)) return "mayor";
  if (/\b(que|cual|cuales|quien|quienes|a que)\b.*\b(organismos?|organos?|ministerios?|ayuntamientos?|administracion|adjudica|adjudican|adjudico|adjudicado|autoriz\w+|contrata|contratan|compra|compran|encarg\w+|gasta|gastan|paga)\b/.test(t)
      && !/\b(empresas?|proveedor(es)?|gana|ganan|ganado|gano|lleva|llevan|llevado)\b/.test(t)) return "organismos";
  if (/\b(quien|quienes|que empresas?|cual|cuales)\b/.test(t) && /\b(gana|ganan|ganado|gano|ganaron|lleva|llevan|llevado|recibe|reciben|cobra|empresas?|proveedor(es)?|adjudicatarios?)\b/.test(t)) return "empresas";
  if (/\bcuant[oa]s ofertas\b|\bcompetencia\b/.test(t)) return "ofertas";
  if (/\bcuant[oa]s\b/.test(t)) return "cuantos";
  if (/\b(cuanto|gasto|gasta|cuesta|coste|importe)\b/.test(t)) return "cuanto";
  return "resumen";
}

const nf = new Intl.NumberFormat("es-ES", { maximumFractionDigits: 1 });
const n0 = new Intl.NumberFormat("es-ES", { maximumFractionDigits: 0 });
const dinero = v => v >= 1e9 ? `${n0.format(v / 1e6)} millones de euros` : v >= 1e6 ? `${nf.format(v / 1e6)} millones de euros` : `${n0.format(v)} euros`;
const porcien = v => `${n0.format(100 * v)} %`;
const lista = (l, y = "y") => l.length < 2 ? l.join("") : `${l.slice(0, -1).join(", ")} ${y} ${l[l.length - 1]}`;

// Preguntas sobre la propia web. "g" son los indicadores generales.
const CONCEPTOS = [
  [/^(hola|buenas|buenos dias|buenas tardes|ayuda|que (puedes|sabes) hacer|como funciona(s)?( esto)?|que puedo preguntar)$/,
    g => `Pregunte por cualquier compra pública: qué se contrató, quién la ganó, qué organismo la adjudicó, cuánto costó o en qué provincia. También entiende años e importes, como «más de 5 millones», y preguntas seguidas, como «¿y en 2025?».`],
  [/^(muchas )?gracias/, () => "De nada. Puede seguir preguntando."],
  [/(que es|que son|que significa|explica\w*|limite|umbral|maximo).*contratos? menor(es)?|contratos? menor(es)?.*(que es|limite|umbral|maximo|significa)/,
    g => `Un contrato menor es el que se adjudica de forma directa, sin concurso, porque su importe es bajo: menos de 40.000 euros en obras y menos de 15.000 en servicios y suministros, sin IVA. En este periodo hay ${n0.format(g.resumen.menores)}, por ${dinero(g.resumen.importe_menores)}. Justo antes del límite hay ${nf.format(g.umbral.servicios_suministros.justo_debajo / g.umbral.servicios_suministros.tramo_anterior)} veces más contratos de servicios que en el tramo anterior.`],
  [/(que es|que significa|explica\w*).*(indice|hhi|herfindahl|concentra)/,
    g => `Mide cuánto depende un órgano de pocos proveedores. Va de casi 0, si reparte entre muchos, a 10.000, si todo va a uno solo; por encima de 2.500 se considera muy concentrado. Lo están ${n0.format(g.concentracion.muy_concentrados)} de los ${n0.format(g.concentracion.total)} órganos medidos.`],
  [/(que es|que significa|explica\w*).*\bute\b/, () => "Una UTE (unión temporal de empresas) es un grupo de empresas que se juntan solo para presentarse a un contrato y ejecutarlo."],
  [/(que es|que significa|explica\w*).*acuerdo marco/, () => "Un acuerdo marco selecciona a varias empresas y fija las condiciones de compras futuras. Su importe es un máximo previsto, no lo que se acaba gastando. Cuando cada ganador trae el importe completo, aquí se cuenta una sola vez."],
  [/(que es|que significa|explica\w*).*(baja|rebaja)/, g => `Es la diferencia entre el presupuesto de licitación y lo que se acaba adjudicando. De media es del ${nf.format(100 * g.resumen.baja_media)} %, y crece cuando se presentan más empresas.`],
  [/(de donde|donde).*(datos|informacion)|fuente de (los )?datos|son (reales|oficiales|fiables)/,
    () => "Todo sale de los datos abiertos de la Plataforma de Contratación del Sector Público, del Ministerio de Hacienda. Cada contrato enlaza con su ficha oficial. El anexo técnico explica cómo se procesan y qué queda fuera."],
  [/(quien|nombre|persona).*(firm(a|o|ado)|persona|funcionari|responsable)/,
    () => "Los datos dicen qué órgano adjudicó cada contrato y de qué organismo depende, pero no el nombre de la persona que firmó. Suele estar en la resolución de adjudicación, que se puede abrir desde la ficha oficial de cada contrato."],
  [/fraude|corrupcion|ilegal|irregular/,
    () => "Estos datos no prueban irregularidades. Señalan patrones que conviene mirar, como los contratos con una sola oferta o los que se quedan justo por debajo del límite, y muchos tienen una explicación."],
];

let d = null, textos = null, lugares = null, ministerios = null, generales = null;
// Los dos ficheros tienen que ser de la misma exportación: se pregunta al servidor.
const NUEVO = { cache: "no-cache" };
const descomprimir = r => {
  if (!r.ok) throw new Error("No se pudo descargar el fichero de búsqueda");
  return new Response(r.body.pipeThrough(new DecompressionStream("gzip"))).json();
};
// Los enlaces llegan aparte, después: hasta entonces una ficha no tiene enlace.
const ficha = i => { const e = d.enlace?.[i]; return !e ? "" : /^https?:/.test(e) ? e : d.ficha + e; };
async function cargar(base) {
  const leer = n => fetch(`${base}/${n}.json`, NUEVO).then(r => r.json());
  const [r, resumen, umbral, concentracion, empresas] = await Promise.all([
    fetch(`${base}/buscador.json.gz`, NUEVO), leer("resumen"), leer("umbral_menor"), leer("concentracion"), leer("empresas")]);
  generales = { resumen, umbral: umbral.umbrales, concentracion, empresas };
  usar(await descomprimir(r));
}

function usar(datos) {
  d = datos;
  // Una cadena normalizada por contrato: objeto, órgano, empresa y provincia.
  const [o, e, p] = [d.organismos.map((x, i) => `${x} ${d.depende?.[i] || ""}`), d.empresas, d.provincias].map(l => l.map(normal));
  ministerios = d.organismos.map((_, i) => (d.depende?.[i] || "").split(" > ").find(x => /^Ministerio /i.test(x)) || "");
  lugares = new Set(p.flatMap(x => x.split(" ")).filter(x => x.length > 3));
  textos = d.objeto.map((x, i) => ` ${normal(x)} ${o[d.organismo[i]]} ${e[d.empresa[i]]} ${p[d.provincia[i]]} `);
}

// La palabra tal como la escribió la persona, para citarla en la respuesta.
const COMO = new Map();
const raiz = p => p.length > 5 && /[^aeiou]es$/.test(p) ? p.slice(0, -2) : p.length > 4 && p.endsWith("s") ? p.slice(0, -1) : p;

function filtrar(f) {
  // Cada palabra (o una equivalente) tiene que empezar alguna palabra del contrato.
  const grupos = f.palabras.map(p => [p, ...(EQUIVALE[p] || [])].map(x => " " + x));
  const hallados = [], porEmpresa = new Map(), porOrganismo = new Map();
  let importe = 0, conOfertas = 0, una = 0;
  for (let i = 0; i < d.n; i++) {
    const v = d.importe[i];
    if (f.min != null && v < f.min || f.max != null && v > f.max) continue;
    if (f.una && d.ofertas[i] !== 1) continue;
    if (f.años.length && !f.años.includes(Math.floor(d.fecha[i] / 10000))) continue;
    if (!grupos.every(g => g.some(p => textos[i].includes(p)))) continue;
    hallados.push(i); importe += v;
    if (d.ofertas[i]) { conOfertas++; if (d.ofertas[i] === 1) una++; }
    const e = porEmpresa.get(d.empresa[i]) || [0, 0], o = porOrganismo.get(d.organismo[i]) || [0, 0];
    porEmpresa.set(d.empresa[i], [e[0] + v, e[1] + 1]); porOrganismo.set(d.organismo[i], [o[0] + v, o[1] + 1]);
  }
  // Los autónomos van juntos y sin nombre: no son una empresa, así que al final.
  const varios = (k, nombres) => nombres[k] === "Persona física" || !nombres[k];
  const primeros = (m, nombres) => [...m].sort((a, b) => varios(a[0], nombres) - varios(b[0], nombres) || b[1][0] - a[1][0]).slice(0, 5)
    .map(([k, [v, n]]) => ({ nombre: nombres[k] === "Persona física" ? "Varios autónomos" : nombres[k] || "Sin identificar", importe: v, n }));
  return { hallados, importe, una: conOfertas ? una / conOfertas : null,
    empresas: primeros(porEmpresa, d.empresas), organismos: primeros(porOrganismo, d.organismos) };
}

// "¿Y en 2025?" sigue hablando de lo anterior: se conservan los filtros que no se cambian.
function continuar(texto, f, previo) {
  const t = normal(texto), sinTema = f.palabras.every(p => lugares.has(p));
  const sigue = /^(y|e|pero|ahora|solo|entonces|de esos|de esas|de ellos)\b/.test(t) || (sinTema && !f.palabras.length && !/\bcontratos?\b/.test(t));
  if (!previo || !sigue) return f;
  const nuevosLugares = f.palabras.filter(p => lugares.has(p));
  // Un tema nuevo ("¿y de autobuses?") sustituye al anterior; un lugar nuevo, solo al lugar.
  const temas = f.palabras.filter(p => !lugares.has(p));
  const antes = previo.palabras.filter(p => lugares.has(p) ? !nuevosLugares.length : !temas.length);
  return { palabras: [...antes, ...f.palabras], años: f.años.length ? f.años : previo.años,
    min: f.min ?? (f.max != null ? null : previo.min), max: f.max ?? (f.min != null ? null : previo.max), una: f.una || previo.una };
}

const describir = f => [f.palabras.length ? `sobre ${lista(f.palabras.map(p => `«${COMO.get(p) || p}»`))}` : "",
  f.años.length ? `de ${lista(f.años.map(String))}` : "", f.min != null ? `de más de ${dinero(f.min)}` : "",
  f.max != null ? `de menos de ${dinero(f.max)}` : "", f.una ? "con una sola oferta" : ""].filter(Boolean).join(", ");

function responder(texto, previo) {
  const limpio = normal(texto), quiere = intencion(texto), g = generales;
  const concepto = CONCEPTOS.find(([patron]) => patron.test(limpio));
  if (concepto) return { texto: concepto[1](g), filtros: previo || null, filas: [] };

  const f = continuar(texto, interpretar(texto), previo);
  const sinFiltros = !f.palabras.length && f.min == null && f.max == null && !f.años.length && !f.una;
  if (sinFiltros) {
    if (quiere === "empresas") return { filtros: null, filas: [], ranking: g.empresas.slice(0, 5).map(e => ({ nombre: e.nombre, importe: e.importe, n: e.adjudicaciones })),
      texto: `En todo el periodo, quien más dinero recibe es ${g.empresas[0].nombre}, con ${dinero(g.empresas[0].importe)}.` };
    if (quiere === "cuanto" || quiere === "cuantos") return { filtros: null, filas: [],
      texto: `En total se adjudicaron ${n0.format(g.resumen.adjudicaciones)} contratos y lotes por ${dinero(g.resumen.importe)} sin IVA, a ${n0.format(g.resumen.empresas)} empresas y autónomos.` };
    if (quiere === "ofertas") return { filtros: null, filas: [],
      texto: `El ${porcien(g.resumen.una_oferta)} de los contratos que no son menores recibió una sola oferta. En los procedimientos abiertos, el ${porcien(g.resumen.una_oferta_abiertos)}.` };
    if (quiere === "resumen") return { filtros: previo || null, filas: [],
      texto: "No he entendido qué contrato busca. Pruebe con un objeto, una empresa, un organismo o una provincia; por ejemplo, «limpieza de hospitales en Sevilla»." };
  }

  let r = filtrar(f), usados = f, nota = "";
  if (!r.hallados.length && f.palabras.length > 1) {
    // Con todas las palabras no hay nada: se prueba a quitar una y se dice cuál.
    const intentos = f.palabras.map((p, i) => ({ quitada: p, f: { ...f, palabras: f.palabras.filter((_, j) => j !== i) } }))
      .map(x => ({ ...x, r: filtrar(x.f) })).filter(x => x.r.hallados.length).sort((a, b) => a.r.hallados.length - b.r.hallados.length);
    if (intentos.length) { ({ r, f: usados } = intentos[0]); nota = `No hay ninguno con todas las palabras; esto es lo que hay sin «${COMO.get(intentos[0].quitada) || intentos[0].quitada}». `; }
  }
  const n = r.hallados.length;
  if (!n) return { filtros: f, filas: [],
    texto: `No encuentro contratos ${describir(f)}. Aquí solo están los que superan ${dinero(d.minimo)} y no son menores. Pruebe con otra palabra o con menos condiciones.` };

  if (quiere === "organismos" && /\bministerios?\b/.test(limpio) && !usados.palabras.some(p => p !== "ministerio")) {
    const suma = new Map();
    for (const i of filtrar({ ...usados, palabras: [] }).hallados) {
      const m = ministerios[d.organismo[i]]; if (!m) continue;
      const [v, k] = suma.get(m) || [0, 0]; suma.set(m, [v + d.importe[i], k + 1]);
    }
    const orden = [...suma].map(([nombre, [importe, k]]) => ({ nombre, importe, n: k })).sort((a, b) => b.importe - a.importe).slice(0, 5);
    if (orden.length) return { filtros: { ...usados, palabras: [] }, filas: [], ranking: orden,
      texto: `El que más adjudica es ${orden[0].nombre}, con ${dinero(orden[0].importe)} en ${n0.format(orden[0].n)} contratos, contando los organismos que dependen de él. Son contratos no menores de más de ${dinero(d.minimo)}.` };
  }
  const contratos = n === 1 ? "un contrato" : `${n0.format(n)} contratos`, de = describir(usados);
  const [e, o] = [r.empresas[0], r.organismos[0]], m = r.hallados[0];
  const base = `Hay ${contratos}${de ? ` ${de}` : ""}, por ${dinero(r.importe)}.`;
  const frases = {
    empresas: () => `Quien más se lleva es ${e.nombre}, con ${dinero(e.importe)} en ${n0.format(e.n)} ${e.n === 1 ? "contrato" : "contratos"}. ${base}`,
    organismos: () => `Quien más adjudica es ${o.nombre}, con ${dinero(o.importe)} en ${n0.format(o.n)} ${o.n === 1 ? "contrato" : "contratos"}. ${base}`,
    mayor: () => `El mayor es de ${dinero(d.importe[m])}: lo adjudicó ${d.organismos[d.organismo[m]]} a ${d.empresas[d.empresa[m]] || "una empresa sin identificar"}. ${n > 1 ? base : ""}`,
    ofertas: () => `${r.una == null ? "No consta cuántas ofertas hubo." : `El ${porcien(r.una)} recibió una sola oferta.`} ${base}`,
    cuanto: () => `Suman ${dinero(r.importe)} en ${contratos}${de ? ` ${de}` : ""}. Quien más se lleva es ${e.nombre}.`,
    cuantos: () => `${base} El mayor es de ${dinero(d.importe[m])}.`,
    resumen: () => n === 1 ? `${base} Lo adjudicó ${o.nombre} a ${e.nombre}.`
      : `${base} Quien más se lleva es ${e.nombre} y quien más adjudica, ${o.nombre}.`,
  };
  return {
    texto: (nota + frases[quiere]()).replace(/\.\.(?=\s|$)/g, ".").trim(), filtros: usados, total: n,
    ranking: n > 1 ? (quiere === "organismos" ? r.organismos : quiere === "empresas" ? r.empresas : null) : null,
    // El fichero ya viene ordenado de mayor a menor importe.
    filas: r.hallados.slice(0, 50).map(i => ({ i,
      objeto: d.objeto[i], organismo: d.organismos[d.organismo[i]], depende: d.depende?.[d.organismo[i]] || "", empresa: d.empresas[d.empresa[i]],
      provincia: d.provincias[d.provincia[i]], fecha: d.fecha[i], importe: d.importe[i], ofertas: d.ofertas[i],
      enlace: ficha(i),
    })),
  };
}

if (typeof self !== "undefined" && typeof importScripts === "function") {
  let previo = null;
  self.onmessage = async ({ data }) => {
    try {
      if (data.cargar) { await cargar(data.cargar); self.postMessage({ listo: true });
        d.enlace = await fetch(`${data.cargar}/enlaces.json.gz`, NUEVO).then(descomprimir)
          .then(e => e.length === d.n ? e : []).catch(() => []);
        self.postMessage({ enlaces: true }); return; }
      if (data.fichas) { self.postMessage({ fichas: data.fichas.map(i => [i, ficha(i)]) }); return; }
      if (data.olvidar) { previo = null; return; }
      const r = responder(data.texto, previo);
      previo = r.filtros;
      self.postMessage({ id: data.id, r });
    } catch (e) { self.postMessage({ error: e.message, id: data.id }); }
  };
} else if (typeof module !== "undefined") {
  module.exports = { interpretar, intencion, responder, usar, generales: g => { generales = g; } };
}
