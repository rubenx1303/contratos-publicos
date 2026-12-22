// Boletín de la Contratación Pública: pinta los JSON de datos/ con Observable Plot.
const TINTA = "#1b1a17", TINTA3 = "#7c766a", SELLO = "#9e2a1f", FILETE = "#c9c0ac", AZUL = "#2f4a5c";
const MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto",
  "septiembre", "octubre", "noviembre", "diciembre"];

const num = (x, d = 0) => x == null ? "—" :
  new Intl.NumberFormat("es-ES", { maximumFractionDigits: d, minimumFractionDigits: d, useGrouping: "always" }).format(x);
const pct = (x, d = 0) => x == null ? "—" : `${num(100 * x, d)}\u00a0%`;
function euros(x) {
  if (x == null) return "—";
  const a = Math.abs(x);
  if (a >= 1e9) return `${num(x / 1e9, 1)} mil M€`;
  if (a >= 1e6) return `${num(x / 1e6, a >= 1e8 ? 0 : 1)} M€`;
  if (a >= 1e4) return `${num(x / 1e3, 0)} mil €`;
  return `${num(x)} €`;
}
const mes = am => { const [a, m] = am.split("-"); return `${MESES[+m - 1]} de ${a}`; };
const $ = id => document.getElementById(id);
const esc = s => String(s ?? "").replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
// Corta un texto largo por la última palabra completa que quepa.
const recortar = (s, n) => s.length <= n ? s : s.slice(0, n).replace(/[\s,;:(]+\S*$/, "") + "…";
const MESES_CORTOS = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"];
const corto = s => (s || "").split("/")[0].trim();
// Nombres que no caben en una casilla del mapa.
const ABREVIADO = { "Ciudad Real": "C. Real", "Guadalajara": "Guadalaj.", "Eivissa y Formentera": "Ibiza",
  "Fuerteventura": "Fuertev.", "Gran Canaria": "G. Canaria", "Santa Cruz de Tenerife": "Tenerife" };

const estiloPlot = { fontFamily: "Public Sans, sans-serif", fontSize: "11px", background: "transparent", color: TINTA };
const ancho = el => Math.max(320, el.clientWidth || 700);

async function cargar(nombre, intentos = 3) {
  // no-cache: pregunta al servidor si hay versión nueva; si no, usa la guardada.
  const r = await fetch(`datos/${nombre}.json`, { cache: "no-cache" }).catch(() => null);
  // Un corte breve de la conexión no debe dejar la página a medias.
  if (!r && intentos > 1) { await new Promise(s => setTimeout(s, 400)); return cargar(nombre, intentos - 1); }
  if (!r?.ok) throw new Error(`No se pudo leer datos/${nombre}.json`);
  return r.json();
}

function tabla(id, columnas, filas, visibles = 15) {
  const t = $(id);
  const cab = `<thead><tr>${columnas.map(c => `<th class="${c.clase || ""}">${c.titulo}</th>`).join("")}</tr></thead>`;
  const cuerpo = filas.map((f, i) => `<tr class="${i >= visibles ? "oculta" : ""}">${
    columnas.map(c => `<td class="${c.clase || ""}">${c.valor(f, i)}</td>`).join("")}</tr>`).join("");
  t.innerHTML = cab + `<tbody>${cuerpo}</tbody>`;
  const boton = document.querySelector(`.mas[data-tabla="${id}"]`);
  if (boton) {
    boton.hidden = filas.length <= visibles;
    boton.onclick = () => { t.querySelectorAll("tr.oculta").forEach(tr => tr.classList.remove("oculta")); boton.hidden = true; };
  }
}

function cifras(id, lista) {
  $(id).innerHTML = lista.map(([v, t, sello]) =>
    `<div class="cifra ${sello ? "sello" : ""}"><b>${v}</b><span>${t}</span></div>`).join("");
}

// I. Resumen y evolución
function resumen(r, mensual) {
  $("edicion").textContent = `Edición de ${mes(r.generado.slice(0, 7))}`;
  $("periodo").textContent = `Adjudicaciones de ${mes(r.desde)} a ${mes(r.hasta)}`;
  $("generado").textContent = `Datos procesados el ${new Date(r.generado).toLocaleDateString("es-ES", { day: "numeric", month: "long", year: "numeric" })}.`;
  $("entradilla").textContent =
    `Entre ${mes(r.desde)} y ${mes(r.hasta)}, el sector público español adjudicó ${num(r.adjudicaciones)} contratos y lotes ` +
    `por ${num(Math.round(r.importe / 1e6))} millones de euros sin IVA, repartidos entre ${num(r.empresas)} empresas y autónomos. ` +
    `${num(r.menores)} de esos contratos fueron menores, adjudicados sin concurso. En los demás, ` +
    `el ${pct(r.una_oferta)} se adjudicó con una sola oferta; en los procedimientos abiertos, donde puede presentarse cualquiera, el ${pct(r.una_oferta_abiertos)}.`;
  cifras("cifras", [
    [num(Math.round(r.importe / 1e9)), "miles de millones de euros, sin IVA"],
    [num(r.adjudicaciones), "contratos y lotes"],
    [num(r.empresas), "adjudicatarios distintos"],
    [num(r.organismos), "órganos de contratación"],
    [pct(r.una_oferta), "con una sola oferta", true],
    [pct(r.baja_media, 1), "rebaja media sobre el presupuesto"],
  ]);
  const el = $("g-mensual"), w = ancho(el);
  const datos = mensual.map(d => ({ ...d, fecha: new Date(d.año_mes + "-15") }));
  el.replaceChildren(
    Plot.plot({
      width: w, height: 230, marginLeft: 56, style: estiloPlot,
      x: { type: "time", label: null, tickFormat: d => d.getMonth() === 0 ? String(d.getFullYear()) : "" },
      y: { label: "millones de euros", grid: true, tickFormat: d => num(d / 1e6) },
      marks: [
        Plot.rectY(datos, { x1: d => d3.timeDay.offset(d.fecha, -12), x2: d => d3.timeDay.offset(d.fecha, 12), y: "importe", fill: TINTA }),
        Plot.ruleY([0], { stroke: TINTA }),
        Plot.tip(datos, Plot.pointerX({ x: "fecha", y: "importe", title: d => `${mes(d.año_mes)}\n${euros(d.importe)}\n${num(d.adjudicaciones)} adjudicaciones` })),
      ],
    }),
    Plot.plot({
      width: w, height: 120, marginLeft: 56, style: estiloPlot,
      x: { type: "time", label: null, ticks: d3.timeMonth.every(3),
           tickFormat: d => d.getMonth() === 0 ? `ene\n${d.getFullYear()}` : MESES_CORTOS[d.getMonth()] },
      y: { label: "una sola oferta", domain: [0, Math.max(0.6, d3.max(datos, d => d.una_oferta))], tickFormat: d => pct(d), ticks: 3, grid: true },
      marks: [
        Plot.lineY(datos, { x: "fecha", y: "una_oferta", stroke: SELLO, strokeWidth: 1.6 }),
        Plot.dot(datos, { x: "fecha", y: "una_oferta", fill: SELLO, r: 2 }),
      ],
    }));
}

// II. Empresas
function empresas(lista) {
  const max = d3.max(lista, d => d.importe);
  tabla("t-empresas", [
    { titulo: "", clase: "orden", valor: (f, i) => i + 1 },
    { titulo: "Adjudicatario", clase: "nombre", valor: f => `${esc(f.nombre)}<span class="detalle">${[f.nif, f.forma_juridica, corto(f.provincia)].filter(Boolean).map(esc).join(" · ")}${f.es_ute ? " · UTE" : ""}</span>` },
    { titulo: "Importe", clase: "num", valor: f => `<span class="barra" style="width:${(60 * f.importe / max).toFixed(1)}px"></span>${euros(f.importe)}` },
    { titulo: "Cuota", clase: "num", valor: f => pct(f.cuota, 2) },
    { titulo: "Contratos", clase: "num", valor: f => num(f.adjudicaciones) },
    { titulo: "Órganos", clase: "num", valor: f => num(f.organismos) },
    { titulo: "Una oferta", clase: "num", valor: f => pct(f.una_oferta) },
    { titulo: "Variantes", clase: "num", valor: f => num(f.variantes_nombre) },
  ], lista, 25);
}

const fechaCorta = k => `${String(k).slice(6, 8)}/${String(k).slice(4, 6)}/${String(k).slice(0, 4)}`;
const enlace = (url, texto) => /^https?:\/\//.test(url || "") ? `<a href="${esc(url)}" target="_blank" rel="noopener">${texto}</a>` : "";
// "Sector Público > ADMINISTRACIÓN GENERAL DEL ESTADO > Ministerio de Defensa" -> sin el primer nivel
const depende = j => [...new Set((j || "").split(" > "))].filter(x => x && x !== "Sector Público").slice(0, 3)
  // "SOCIEDADES, FUNDACIONES y CONSORCIOS ESTATALES" -> en minúsculas
  .map(x => x.includes(" ") && (x.match(/\p{Lu}/gu) || []).length > x.length * .6
    ? (x[0] + x.slice(1).toLowerCase()).replace("del estado", "del Estado") : x).join(" · ");

function mayores(lista) {
  tabla("t-mayores", [
    { titulo: "Órgano que adjudica", clase: "nombre", valor: f => `${esc(f.organismo)}<span class="detalle">${esc(depende(f.jerarquia))}</span>` },
    { titulo: "Contrato", clase: "nombre", valor: f => `${esc(recortar(f.objeto || "", 130))}<span class="detalle">${[f.procedimiento, f.ofertas ? `${num(f.ofertas)} ${f.ofertas === 1 ? "oferta" : "ofertas"}` : ""].filter(Boolean).map(esc).join(" · ")}</span>` },
    { titulo: "Empresa", clase: "nombre", valor: f => esc(f.empresa || "") },
    { titulo: "Importe", clase: "num", valor: f => `${euros(f.importe)}<span class="detalle">${fechaCorta(f.fecha)}</span><span class="detalle">${enlace(f.enlace, "Ver ficha")}</span>` },
  ], lista, 12);
}

// Consulta de contratos: buscador.js entiende la pregunta y busca, en segundo plano.
function consulta() {
  const campo = $("q"), hilo = $("hilo");
  let worker = null, listo = false, id = 0;
  const pendientes = new Map();
  const preparar = () => {
    if (worker) return;
    worker = new Worker("buscador.js?v=2");
    worker.onmessage = ({ data }) => {
      if (data.listo) { listo = true; pendientes.forEach((p, k) => worker.postMessage({ id: k, texto: p.texto })); return; }
      // Fichas ya pintadas antes de que llegaran los enlaces.
      if (data.enlaces) { worker.postMessage({ fichas: [...hilo.querySelectorAll("[data-ficha]:empty")].map(x => +x.dataset.ficha) }); return; }
      if (data.fichas) { data.fichas.forEach(([i, url]) => hilo.querySelectorAll(`[data-ficha="${i}"]:empty`).forEach(x => { x.innerHTML = enlace(url, "Ver ficha"); })); return; }
      if (data.error) { pendientes.forEach(p => { p.nodo.textContent = `${data.error}. Recargue la página para volver a intentarlo.`; }); pendientes.clear(); return; }
      const p = pendientes.get(data.id);
      if (p) { pendientes.delete(data.id); contestar(p.nodo, data.r); }
    };
    worker.onerror = () => pendientes.forEach(p => { p.nodo.textContent = "La consulta no funciona en este navegador."; });
    worker.postMessage({ cargar: "datos" });
  };

  function preguntar(texto) {
    texto = texto.trim();
    if (!texto) return;
    preparar();
    const turno = document.createElement("div");
    turno.className = "turno";
    turno.innerHTML = `<p class="pregunta">${esc(texto)}</p><div class="respuesta"></div>`;
    const nodo = turno.querySelector(".respuesta");
    nodo.textContent = listo ? "Buscando…" : "Cargando los contratos; solo ocurre la primera vez…";
    hilo.append(turno);
    $("borrar").hidden = false;
    campo.value = "";
    pendientes.set(++id, { texto, nodo });
    if (listo) worker.postMessage({ id, texto });
    hilo.scrollTop = hilo.scrollHeight;
  }

  function contestar(nodo, r) {
    const ranking = r.ranking ? `<ol class="ranking">${r.ranking.map(x =>
      `<li><span>${esc(x.nombre)}</span><b>${euros(x.importe)}</b></li>`).join("")}</ol>` : "";
    const ficha = x => `<li><b>${euros(x.importe)}</b><div>${esc(x.objeto.length < 160 ? x.objeto : x.objeto.replace(/\s+\S*$/, "") + "…")}<span class="detalle">${
      [x.organismo, depende(x.depende), x.empresa && `a ${x.empresa}`, fechaCorta(x.fecha), x.ofertas ? `${num(x.ofertas)} ${x.ofertas === 1 ? "oferta" : "ofertas"}` : ""]
        .filter(Boolean).map(esc).join(" · ")} <span data-ficha="${x.i}">${enlace(x.enlace, "Ver ficha")}</span></span></div></li>`;
    const visibles = 4, mas = r.filas.length > visibles;
    nodo.innerHTML = `<p>${esc(r.texto)}</p>${ranking}${r.filas.length ? `<ul class="fichas">${r.filas.slice(0, visibles).map(ficha).join("")}</ul>` : ""}${
      mas ? `<button type="button" class="mas">Ver ${r.total > r.filas.length ? "los 50 mayores" : `los ${r.filas.length}`}</button>` : ""}`;
    if (mas) nodo.querySelector(".mas").onclick = e => {
      nodo.querySelector(".fichas").insertAdjacentHTML("beforeend", r.filas.slice(visibles).map(ficha).join("")); e.target.remove(); };
    // La pregunta queda arriba, con su respuesta debajo.
    hilo.scrollTop = nodo.parentElement.offsetTop;
  }

  campo.addEventListener("focus", preparar, { once: true });
  $("f-buscar").addEventListener("submit", e => { e.preventDefault(); preguntar(campo.value); });
  $("borrar").onclick = () => {
    hilo.replaceChildren(); pendientes.clear(); $("borrar").hidden = true;
    if (listo) worker.postMessage({ olvidar: true });
  };
  document.querySelectorAll(".consulta-ejemplos button").forEach(b => b.onclick = () => preguntar(b.textContent));
}

// III. Concentración
function concentracion(c) {
  $("texto-concentracion").textContent =
    `Se han medido los ${num(c.total)} órganos de contratación con al menos ${c.minimo_adjudicaciones} adjudicaciones y ${num(c.minimo_importe / 1e6)} M€ adjudicados. ` +
    `En ${num(c.muy_concentrados)} (${pct(c.muy_concentrados / c.total)}) el gasto está muy concentrado, y en ` +
    `${num(c.mitad_a_uno)} un solo proveedor se lleva la mitad o más de todo lo que adjudican.`;
  const el = $("g-hhi");
  const datos = c.distribucion.map(d => ({ x1: d.tramo * 1000, x2: (d.tramo + 1) * 1000, n: d.count }));
  el.replaceChildren(Plot.plot({
    width: ancho(el), height: 244, marginLeft: 44, marginBottom: 44, marginRight: 24, style: estiloPlot,
    x: { label: "índice de concentración", labelOffset: 40, domain: [0, 10000], tickFormat: d => num(d) },
    y: { label: "órganos", grid: true, tickFormat: d => num(d) },
    marks: [
      Plot.rectY(datos, { x1: "x1", x2: "x2", y: "n", fill: d => d.x1 >= 3000 ? SELLO : TINTA, inset: 1 }),
      Plot.ruleX([2500], { stroke: SELLO, strokeDasharray: "3,3" }),
      Plot.text([2500], { x: d => d, frameAnchor: "top", dx: 4, dy: 4, textAnchor: "start", text: () => "2.500: muy concentrado", fill: SELLO }),
      Plot.ruleY([0]),
    ],
  }));
  tabla("t-concentracion", [
    { titulo: "", clase: "orden", valor: (f, i) => i + 1 },
    { titulo: "Órgano de contratación", clase: "nombre", valor: f => `${esc(f.organismo)}<span class="detalle">${esc(depende(f.jerarquia))}</span>` },
    { titulo: "Primer proveedor", clase: "nombre", valor: f => esc(f.primer_proveedor) },
    { titulo: "Se lleva", clase: "num", valor: f => pct(f.cuota_primero) },
    { titulo: "Índice", clase: "num", valor: f => num(f.hhi) },
    { titulo: "Proveedores", clase: "num", valor: f => num(f.proveedores) },
    { titulo: "Importe", clase: "num", valor: f => euros(f.importe) },
  ], c.organismos, 15);
}

// IV. Competencia
function competencia(c, r) {
  const una = c.por_ofertas.find(d => d.ofertas === "1"), muchas = c.por_ofertas.find(d => d.ofertas === "11+");
  $("texto-competencia").textContent =
    `En los contratos que no son menores llegan de media ${num(r.ofertas_media, 1)} ofertas, pero el ${pct(r.una_oferta)} ` +
    `se adjudica con una sola. Una parte es normal, porque el procedimiento negociado sin publicidad invita a empresas concretas, ` +
    `pero en los procedimientos abiertos, donde puede presentarse cualquiera, sigue siendo el ${pct(r.una_oferta_abiertos)}. Cuando solo hay un candidato, la Administración paga casi lo que había presupuestado: ` +
    `la rebaja media es del ${pct(una?.baja_media, 1)}, frente al ${pct(muchas?.baja_media, 1)} cuando compiten más de diez empresas. ` +
    `La rebaja se mide en los contratos con un solo ganador, sin contar precios simbólicos ni unitarios.`;
  const el = $("g-ofertas");
  el.replaceChildren(Plot.plot({
    width: ancho(el), height: 275, marginLeft: 48, marginBottom: 56, style: estiloPlot,
    x: { label: "ofertas recibidas", labelOffset: 52, domain: c.por_ofertas.map(d => d.ofertas), padding: 0.25 },
    y: { label: "rebaja media", grid: true, tickFormat: d => pct(d) },
    marks: [
      Plot.barY(c.por_ofertas, { x: "ofertas", y: "baja_media", fill: d => d.ofertas === "1" ? SELLO : TINTA }),
      Plot.text(c.por_ofertas, { x: "ofertas", y: "baja_media", text: d => pct(d.baja_media, 1), dy: -8, fill: TINTA }),
      // En pantallas estrechas no caben uno al lado de otro.
      ancho(el) < 560 ? null : Plot.text(c.por_ofertas, { x: "ofertas", y: 0, text: d => `${num(d.adjudicaciones)} contratos`, dy: 30, fill: TINTA3, fontSize: 9 }),
      Plot.ruleY([0]),
    ],
  }));
  tabla("t-procedimiento", [
    { titulo: "Procedimiento", clase: "nombre", valor: f => esc(f.nombre_procedimiento || "Sin indicar") },
    { titulo: "Contratos", clase: "num", valor: f => num(f.adjudicaciones) },
    { titulo: "Importe", clase: "num", valor: f => euros(f.importe) },
    { titulo: "Ofertas de media", clase: "num", valor: f => num(f.ofertas_media, 1) },
    { titulo: "Con una sola oferta", clase: "num", valor: f => pct(f.una_oferta) },
  ], c.por_procedimiento, 20);
}

// V. Umbral del contrato menor
function umbral(u) {
  const s = u.umbrales.servicios_suministros, o = u.umbrales.obras;
  const veces = g => g.justo_debajo / Math.max(g.tramo_anterior, 1);
  cifras("cifras-umbral", [
    [`${num(veces(s), 1)} veces`, `más contratos de servicios entre 14.250 y 15.000 € que entre 13.500 y 14.250 €`, true],
    [num(s.justo_debajo), "servicios y suministros en el último 5 % antes del límite"],
    [`${num(veces(o), 1)} veces`, `más obras entre 38.000 y 40.000 € que entre 36.000 y 38.000 €`, true],
    [num(o.justo_debajo), "obras en el último 5 % antes del límite"],
  ]);
  for (const [grupo, id] of [["servicios_suministros", "g-umbral-servicios"], ["obras", "g-umbral-obras"]]) {
    const lim = u.umbrales[grupo].umbral, el = $(id);
    const datos = u.histograma.filter(d => d.grupo === grupo && d.desde < lim * 1.25);
    el.replaceChildren(Plot.plot({
      width: ancho(el), height: 260, marginLeft: 48, style: estiloPlot,
      x: { label: "importe sin IVA (€)", tickFormat: d => num(d) },
      y: { label: "contratos", grid: true, tickFormat: d => num(d) },
      marks: [
        Plot.rectY(datos, { x1: "desde", x2: d => d.desde + u.tramo, y: "count", inset: 0.5,
          fill: d => d.desde >= lim * 0.95 && d.desde < lim ? SELLO : TINTA,
          title: d => `${num(d.desde)}–${num(d.desde + u.tramo)} €: ${num(d.count)} contratos` }),
        Plot.ruleX([lim], { stroke: SELLO, strokeDasharray: "3,3" }),
        Plot.text([lim], { x: d => d, frameAnchor: "top", dx: -4, dy: 2, textAnchor: "end", text: () => `límite: ${num(lim)} €`, fill: SELLO }),
        Plot.ruleY([0]),
      ],
    }));
  }
}

// VI. Menores repetidos
function repetidos(m) {
  $("texto-repetidos").textContent =
    `Hay ${num(m.grupos)} casos en los que un mismo órgano encargó tres o más contratos menores a la misma empresa, ` +
    `el mismo año y para el mismo tipo de prestación, y que juntos superan el límite del contrato menor: ` +
    `${num(m.contratos)} contratos por ${euros(m.importe)}.`;
  tabla("t-repetidos", [
    { titulo: "Órgano", clase: "nombre", valor: f => esc(f.organismo) },
    { titulo: "Adjudicatario", clase: "nombre", valor: f => `${esc(f.empresa)}<span class="detalle">${esc(f.nombre_division)}</span>` },
    { titulo: "Año", clase: "num", valor: f => f.año },
    { titulo: "Contratos", clase: "num", valor: f => num(f.contratos) },
    { titulo: "Suman", clase: "num", valor: f => euros(f.importe) },
    { titulo: "El mayor", clase: "num", valor: f => euros(f.mayor) },
    { titulo: "Límite", clase: "num", valor: f => euros(f.umbral) },
  ], m.casos, 15);
}

// VII. Territorio: cartograma con una casilla por provincia
const CASILLAS = {
  ES111: [1, 1], ES112: [2, 1], ES120: [3, 1], ES130: [4, 1], ES213: [5, 1], ES212: [6, 1],
  ES114: [1, 2], ES113: [2, 2], ES413: [3, 2], ES414: [4, 2], ES412: [5, 2], ES211: [6, 2], ES220: [7, 2], ES241: [8, 2], ES513: [9, 2], ES512: [10, 2],
  ES419: [3, 3], ES418: [4, 3], ES417: [5, 3], ES230: [6, 3], ES243: [7, 3], ES514: [9, 3], ES511: [10, 3],
  ES415: [3, 4], ES411: [4, 4], ES416: [5, 4], ES424: [6, 4], ES242: [7, 4], ES522: [8, 4], ES532: [11, 4], ES533: [12, 4],
  ES432: [3, 5], ES425: [4, 5], ES300: [5, 5], ES423: [6, 5], ES523: [7, 5], ES531: [10, 5],
  ES431: [3, 6], ES422: [4, 6], ES421: [5, 6], ES620: [6, 6], ES521: [7, 6],
  ES615: [2, 7], ES618: [3, 7], ES613: [4, 7], ES616: [5, 7],
  ES612: [3, 8], ES617: [4, 8], ES614: [5, 8], ES611: [6, 8],
  ES630: [3, 9], ES640: [6, 9], ES708: [5, 10],
  ES707: [1, 10], ES709: [2, 10], ES705: [3, 10], ES704: [4, 10], ES703: [1, 11], ES706: [2, 11],
};
const MEDIDAS = {
  importe: { titulo: "Importe adjudicado", fmt: euros, escala: v => d3.scaleSequentialLog(v, d3.interpolateRgb("#efe2d6", "#6e1a12")) },
  una_oferta: { titulo: "Contratos no menores con una sola oferta", fmt: x => pct(x), escala: v => d3.scaleSequential(v, d3.interpolateRgb("#efe2d6", "#6e1a12")) },
  pyme: { titulo: "Adjudicaciones a pymes", fmt: x => pct(x), escala: v => d3.scaleSequential(v, d3.interpolateRgb("#e3e6e3", "#1f3443")) },
};
function mapa(provincias, medida) {
  const m = MEDIDAS[medida];
  const valores = provincias.filter(p => CASILLAS[p.nuts] && p[medida] != null && p[medida] > 0);
  const escala = m.escala(d3.extent(valores, p => p[medida]));
  $("g-mapa").innerHTML = valores.map(p => {
    const [c, f] = CASILLAS[p.nuts], color = d3.color(escala(p[medida]));
    const oscura = (0.299 * color.r + 0.587 * color.g + 0.114 * color.b) < 140;
    return `<div class="casilla ${oscura ? "oscura" : ""}" style="grid-column:${c};grid-row:${f};background:${color}"
      title="${esc(p.provincia)} (${esc(p.comunidad)})\n${m.titulo}: ${m.fmt(p[medida])}\n${num(p.adjudicaciones)} adjudicaciones">
      ${esc(ABREVIADO[corto(p.provincia)] || corto(p.provincia))}<small>${m.fmt(p[medida])}</small></div>`;
  }).join("");
  const ordenadas = [...valores].sort((a, b) => b[medida] - a[medida]);
  $("pie-mapa").textContent = `${m.titulo}. Más alto: ${corto(ordenadas[0]?.provincia)} (${m.fmt(ordenadas[0]?.[medida])}); ` +
    `más bajo: ${corto(ordenadas.at(-1)?.provincia)} (${m.fmt(ordenadas.at(-1)?.[medida])}). Cada casilla es una provincia o isla, colocada de forma aproximada.`;
}
function sectores(lista) {
  const el = $("g-sectores");
  const datos = lista.slice(0, 14).map(d => ({ ...d, nombre: recortar(d.nombre_division.replace(/\.$/, ""), 48) }));
  el.replaceChildren(Plot.plot({
    width: ancho(el), height: 520, marginLeft: 8, marginRight: 74, style: estiloPlot,
    x: { axis: null }, y: { axis: null, domain: datos.map(d => d.nombre), padding: 0.62 },
    marks: [
      Plot.barX(datos, { y: "nombre", x: "importe", fill: TINTA }),
      Plot.text(datos, { y: "nombre", x: 0, text: "nombre", textAnchor: "start", dy: -15, fill: TINTA, fontSize: 11 }),
      Plot.text(datos, { y: "nombre", x: "importe", text: d => euros(d.importe), textAnchor: "start", dx: 4, fill: TINTA3 }),
    ],
  }));
}

// XI. Anexo
function anexo(cal, r) {
  const t = cal.tablas, n = k => num(t[k] ?? 0);
  const gb = cal.zip_bytes / 1e9;
  const pasos = [
    ["Descarga", `${cal.zips} ficheros ZIP oficiales, ${num(gb, 1)} GB comprimidos. Solo se baja lo que cambia (ETag).`, "Python"],
    ["Bronce", `${n("bronce/entradas")} entradas XML tal cual llegan, sin interpretar. Carga idempotente por tandas.`, "Spark · Delta Lake"],
    ["Plata", `${n("plata/versiones")} versiones depuradas, ${n("plata/expedientes")} expedientes vigentes (MERGE) y ${n("plata/empresas")} empresas unificadas.`, "Spark · Delta Lake"],
    ["Oro", `Modelo en estrella: ${n("oro/hechos_adjudicacion")} adjudicaciones, ${n("oro/dim_organismo")} versiones de órganos (SCD tipo 2).`, "Spark · Delta Lake"],
    ["Calidad y web", `${cal.comprobaciones.length} comprobaciones; si falla una grave no se publica nada. Indicadores en JSON.`, "pytest · Observable Plot"],
  ];
  $("flujo").innerHTML = pasos.map(([a, b, c]) => `<li><b>${a}</b>${b}<em>${c}</em></li>`).join("");
  tabla("t-calidad", [
    { titulo: "Comprobación", clase: "nombre", valor: f => `${esc(f.descripcion)}<span class="detalle">${esc(f.tabla)} · ${f.nivel}</span>` },
    { titulo: "Valor", clase: "num", valor: f => num(f.valor, f.valor % 1 ? 2 : 0) },
    { titulo: "", clase: "num", valor: f => `<span class="estado ${f.ok ? "ok" : "fallo"}">${f.ok ? "CORRECTO" : (f.nivel === "error" ? "FALLO" : "AVISO")}</span>` },
  ], cal.comprobaciones, 50);
}

// VIII, IX y X. Casos revisados a mano (casos.json) y erratas detectadas
const captura = c => `<a class="ampliar" href="capturas/${c.imagen}.webp" target="_blank" title="Ver la captura a tamaño completo"><img src="capturas/${c.imagen}.webp" width="${c.ancho}" height="${c.alto}" loading="lazy" alt="Captura de la ficha oficial: ${esc(c.titulo)}"></a>`;

const CLASES = {
  iva: ["El IVA está incluido en la casilla «sin IVA»", "El importe sin IVA es, al céntimo, el presupuesto con IVA."],
  supera_presupuesto: ["Más de cinco veces el presupuesto", "También supera cinco veces el valor estimado (diez, en ventas y concesiones)."],
  menor_imposible: ["Contrato menor por encima de cualquier límite legal", "O el importe está mal, o no era un contrato menor. Algunos son obras urgentes, como las de la DANA, publicadas como menores."],
  coma: ["Justo cien veces el presupuesto", "Se perdió la coma de los céntimos."],
  nif_organo: ["El ganador lleva el NIF del propio organismo", "Se puso el del que paga en lugar del que cobra."],
  listado_menores: ["Muchos contratos en una sola línea", "Relaciones trimestrales de contratos menores publicadas como si fueran uno."],
  sin_presupuesto: ["Techo de un acuerdo marco repetido", "Cada ganador figura con el máximo de todo el acuerdo. No es una errata, pero sumarlos no tiene sentido."],
};

function casos(c, erratas) {
  $("l-atencion").innerHTML = c.atencion.map(x => `<article class="caso">
    <div><h3>${esc(x.titulo)}</h3><p>${esc(x.texto)}</p><p class="contexto"><b>A tener en cuenta.</b> ${esc(x.contexto)}</p></div>
    <div><dl>${x.datos.map(([a, b]) => `<dt>${esc(a)}</dt><dd>${esc(b)}</dd>`).join("")}
      <dt>Fichas oficiales</dt><dd>${x.enlaces.map(([t, u]) => enlace(u, esc(t))).join("<br>")}</dd></dl></div>${x.lista ? `
    <div class="lista"><h4>${esc(x.lista.titulo)}</h4><div class="tabla-marco"><table id="t-lista" class="tabla"></table></div>
      <button class="mas" data-tabla="t-lista">Ver los ${x.lista.filas.length} municipios</button><p class="pie">${esc(x.lista.nota)}</p></div>` : ""}
  </article>`).join("");
  tabla("t-lista", [
    { titulo: "Municipio", clase: "nombre", valor: f => `${esc(f[0])}${f[0] === f[1] ? "" : `<span class="detalle">${esc(f[1])}</span>`}` },
    { titulo: "Importe", clase: "num", valor: f => euros(f[4]) },
    { titulo: "Adjudicaciones", clase: "num", valor: f => num(f[2]) },
    { titulo: "Con una sola oferta", clase: "num", valor: f => num(f[3]) },
  ], c.atencion.find(x => x.lista).lista.filas, 10);

  const prueba = x => x.imagen ? captura(x)
    : `<dl class="transcripcion">${x.ficha.map(([a, b, mal]) => `<dt>${esc(a)}</dt><dd>${mal ? `<mark>${esc(b)}</mark>` : esc(b)}</dd>`).join("")}</dl>`;
  $("l-erratas").innerHTML = c.erratas.map((x, i) => `<article class="caso errata"${i >= 6 ? " hidden" : ""}>
    <div><h3>${esc(x.titulo)}</h3><p>${esc(x.falla)}</p>
      <dl><dt>Dónde</dt><dd>${esc(x.donde)}</dd><dt>Adjudicatario</dt><dd>${esc(x.gana)}</dd></dl></div>
    <figure>${prueba(x)}<figcaption>${x.imagen ? "Captura" : "Transcripción literal"} de la ficha oficial. ${enlace(x.enlace, "Comprobar en la ficha")}</figcaption></figure>
  </article>`).join("");
  $("nota-erratas").textContent = `Fichas consultadas el ${c.revisado}. Las capturas solo recortan la parte que interesa; la línea de puntos indica que se ha saltado texto. ` +
    "La Plataforma de Contratación del Estado no permite capturas automáticas: sus fichas se transcriben palabra por palabra, con el error subrayado. Si el organismo corrige el anuncio, el enlace mostrará ya el dato bueno.";
  $("mas-erratas").onclick = e => { document.querySelectorAll(".errata[hidden]").forEach(a => a.hidden = false); e.target.hidden = true; };

  $("l-curiosidades").innerHTML = c.curiosidades.map(x => `<article><h3>${esc(x.titulo)}</h3><p>${esc(x.texto)}</p>${
    x.imagen ? captura(x) : ""}${x.enlace ? `<p class="pie">${enlace(x.enlace, "Ficha oficial")}</p>` : ""}</article>`).join("");

  tabla("t-clases", [
    { titulo: "Qué pasa", clase: "nombre", valor: f => `${CLASES[f.clase][0]}<span class="detalle">${CLASES[f.clase][1]}</span>` },
    { titulo: "Adjudicaciones", clase: "num", valor: f => num(f.n) },
    { titulo: "Importe publicado", clase: "num", valor: f => euros(f.importe) },
    { titulo: "En las sumas", clase: "num", valor: f => f.clase === "iva" || f.clase === "nif_organo" ? "se incluye" : "se aparta" },
  ], erratas.clases.filter(f => CLASES[f.clase]));
  tabla("t-sospechosos", [
    { titulo: "Órgano y contrato", clase: "nombre", valor: f => `${enlace(f.enlace, esc(recortar(f.objeto, 110)))}<span class="detalle">${esc([f.organismo, depende(f.jerarquia)].filter(Boolean).join(" · "))}</span>` },
    { titulo: "Adjudicatario", clase: "nombre", valor: f => esc(f.empresa ?? "—") },
    { titulo: "Presupuesto", clase: "num", valor: f => euros(f.presupuesto_sin_iva || f.importe_estimado) },
    { titulo: "Publicado", clase: "num", valor: f => euros(f.importe_sin_iva) },
  ], erratas.casos, 12);
}

async function main() {
  consulta();
  const [r, mensual, emp, may, conc, comp, umb, rep, prov, sec, cal, err, cas] = await Promise.all(
    ["resumen", "mensual", "empresas", "mayores", "concentracion", "competencia", "umbral_menor",
      "menores_repetidos", "provincias", "sectores", "calidad", "erratas", "../casos"].map(n => cargar(n)));
  const pintar = () => {
    resumen(r, mensual); concentracion(conc); competencia(comp, r); umbral(umb); sectores(sec);
  };
  pintar();
  empresas(emp); mayores(may); repetidos(rep); anexo(cal, r); casos(cas, err);
  // Las secciones crecen al llegar los datos: se vuelve a la que pedía el enlace.
  if (/^#[a-z]+$/.test(location.hash)) document.querySelector(location.hash)?.scrollIntoView({ behavior: "instant" });
  let medida = "importe";
  mapa(prov, medida);
  document.querySelectorAll(".selector button").forEach(b => b.onclick = () => {
    document.querySelectorAll(".selector button").forEach(x => x.classList.toggle("activo", x === b));
    medida = b.dataset.medida; mapa(prov, medida);
  });
  let espera;
  addEventListener("resize", () => { clearTimeout(espera); espera = setTimeout(pintar, 200); });
}
main().catch(e => {
  document.querySelector("main").insertAdjacentHTML("afterbegin", `<p class="aviso">${esc(e.message)}</p>`);
  console.error(e);
});
