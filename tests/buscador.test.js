// Cómo interpreta el buscador de la web lo que escribe la gente: node --test tests/
const test = require("node:test");
const assert = require("node:assert");
const { interpretar, intencion, responder, usar, generales } = require("../web/buscador.js");

const casos = [
  ["hospital 2025 más de 1 millón", { min: 1e6, años: [2025], palabras: ["hospital"] }],
  ["¿Quién ha ganado los contratos de limpieza en Sevilla?", { palabras: ["limpieza", "sevilla"] }],
  ["obras entre 500.000 y 2 millones", { min: 5e5, max: 2e6, palabras: ["obra"] }],
  ["entre 1 y 2 millones", { min: 1e6, max: 2e6 }],
  ["menos de 300.000 € colegios", { max: 3e5, palabras: ["colegio"] }],
  ["entre 2024 y 2025 autobuses", { años: [2024, 2025], palabras: ["autobus"] }],
  ["más de 1,5 M€ Indra", { min: 1.5e6, palabras: ["indra"] }],
  ["radares con una sola oferta en 2026", { una: true, años: [2026], palabras: ["radar"] }],
];
for (const [texto, esperado] of casos) {
  test(texto, () => assert.deepStrictEqual(interpretar(texto),
    { min: null, max: null, años: [], una: false, palabras: [], ...esperado }));
}

const preguntas = [
  ["¿Quién gana más contratos de limpieza?", "empresas"], ["¿Qué organismo compra más autobuses?", "organismos"],
  ["¿Quién ha adjudicado el contrato de los tanques?", "organismos"], ["¿Cuánto se gasta en comedores?", "cuanto"],
  ["¿Cuántos contratos tiene Indra?", "cuantos"], ["¿Cuál es el contrato más grande de Sevilla?", "mayor"],
  ["autobuses 2025", "resumen"], ["¿Qué empresas se llevan las obras?", "empresas"],
];
for (const [texto, quiere] of preguntas) test(`intención: ${texto}`, () => assert.equal(intencion(texto), quiere));

test("conversación", () => {
  generales({ resumen: { menores: 10, importe_menores: 1e6, baja_media: .1 }, umbral: { servicios_suministros: { justo_debajo: 30, tramo_anterior: 10 } }, concentracion: { muy_concentrados: 1, total: 5 }, empresas: [] });
  usar({ minimo: 1e5, ficha: "https://ficha/", n: 4,
    organismos: ["Ayuntamiento de Sevilla", "Generalitat"], empresas: ["Limpiezas Uno SL", "Buses SA"], provincias: ["Sevilla", "Barcelona"],
    objeto: ["Servicio de limpieza de colegios", "Servei de neteja d'escoles", "Limpieza de edificios", "Autobuses eléctricos"],
    organismo: [0, 1, 0, 0], empresa: [0, 0, 0, 1], provincia: [0, 1, 0, 0],
    fecha: [20250110, 20250210, 20240310, 20250410], importe: [3e6, 2e6, 1e6, 5e5], ofertas: [1, 3, 2, 1], enlace: ["a", "https://otra/", "", "b"] });
  const uno = responder("contratos de limpieza", null);
  assert.equal(uno.total, 3);                                         // incluye "neteja"
  const dos = responder("¿y en 2025?", uno.filtros);
  assert.equal(dos.total, 2);                                         // sigue hablando de limpieza
  const tres = responder("¿y en Barcelona?", dos.filtros);
  assert.equal(tres.total, 1);
  assert.equal(responder("¿y en Sevilla?", tres.filtros).total, 1);   // cambia el lugar, no el tema
  assert.equal(responder("autobuses", tres.filtros).total, 1);        // tema nuevo: empieza de cero
  assert.match(responder("¿Qué es un contrato menor?", null).texto, /15\.000/);
  assert.match(responder("limpieza de submarinos", null).texto, /sin «submarinos»/);
  assert.equal(responder("zzzz", null).filas.length, 0);
  assert.equal(uno.filas[0].enlace, "https://ficha/a");
  assert.equal(uno.filas[2].enlace, "");
  usar({ minimo: 1e5, ficha: "", n: 3, organismos: ["Ayuntamiento"], empresas: ["Luces SA"], provincias: ["Madrid"],
    objeto: ["Alumbrado ornamental navideño", "Iluminación de Navidad", "Enllumenat de Nadal"],
    organismo: [0, 0, 0], empresa: [0, 0, 0], provincia: [0, 0, 0], fecha: [20250110, 20250110, 20250110], importe: [1e6, 1e6, 1e6], ofertas: [1, 1, 1], enlace: ["", "", ""] });
  for (const t of ["luces de Navidad", "iluminación de Navidad", "alumbrado de Navidad"]) assert.equal(responder(t, null).total, 3, t);
});
