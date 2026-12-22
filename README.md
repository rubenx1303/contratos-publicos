# Boletín de la Contratación Pública

**¿Quién gana los contratos del sector público en España?** Pipeline de datos que descarga todas las licitaciones y contratos menores que publica la Plataforma de Contratación del Sector Público, los procesa con **Apache Spark** y **Delta Lake** y publica los resultados en una web con forma de boletín oficial.

**Web:** https://rubenx1303.github.io/contratos-publicos/

![Portada y resumen del boletín](docs/img/resumen.png)

## Qué responde

- **Quién se lleva el dinero.** Las empresas que más importe reciben, después de unificar las distintas formas en que aparece escrita cada una.
- **Qué órganos dependen de un proveedor.** Índice de concentración (Herfindahl-Hirschman) de cada órgano de contratación.
- **Cuánta competencia hay.** Cuántos contratos se adjudican con una sola oferta y cuánto más se paga entonces.
- **El umbral del contrato menor.** Los contratos menores se adjudican sin concurso si no pasan de 15.000 € (servicios y suministros) o 40.000 € (obras). La pregunta es si se amontonan justo por debajo de esos límites.
- **Qué organismo adjudicó cada contrato.** Los mayores contratos salen con su órgano, el organismo del que depende y el enlace a la ficha oficial.
- **Lo que pregunte cada uno.** La web tiene una caja de preguntas que contesta con frases y con los contratos encontrados.
- **Contratos menores repetidos.** Mismo órgano, misma empresa, mismo año y mismo tipo de prestación, sumando más que el límite.
- **Qué adjudicaciones llaman la atención.** Seis casos con quién adjudica, de quién depende, quién gana y el contexto que puede explicarlo. Son indicios, no irregularidades probadas.
- **Qué anuncios oficiales tienen erratas.** Catorce casos contrastados en su ficha oficial, con captura o transcripción literal y enlace, y la lista de los mayores importes imposibles.

## Lo que sale

Datos de enero de 2024 a noviembre de 2026:

| | |
|---|---|
| Contratos y lotes adjudicados | **2.153.007**, por **243.420 M€** sin IVA |
| Adjudicatarios distintos | 293.324 empresas y autónomos |
| Órganos de contratación | 18.325 |
| Contratos menores | 1.418.221, por 6.084 M€ |
| Contratos no menores con **una sola oferta** | **43 %** (37 % en los procedimientos abiertos) |
| Rebaja sobre el presupuesto con una oferta / con más de diez | **4,5 %** / **26,0 %** |
| Procedimiento negociado sin publicidad | 91 % con una sola oferta, 42.100 M€ |
| Servicios menores en el último 5 % antes de 15.000 € | **3,3 veces** más que en el 5 % anterior |
| Obras menores en el último 5 % antes de 40.000 € | **3,5 veces** más que en el 5 % anterior |
| Menores repetidos (mismo órgano, empresa, año y objeto, por encima del límite) | 12.066 casos, 103.089 contratos, 626 M€ |
| Órganos con gasto muy concentrado (índice > 2.500) | 425 de 4.531 |

![El umbral del contrato menor](docs/img/umbral-menor.png)

| | |
|---|---|
| ![Preguntas al boletín](docs/img/preguntas.png) | ![Mayores contratos y órgano que los adjudicó](docs/img/mayores-contratos.png) |
| ![Adjudicatarios](docs/img/adjudicatarios.png) | ![Concentración](docs/img/concentracion.png) |
| ![Competencia](docs/img/competencia.png) | ![Territorio y sectores](docs/img/territorio.png) |
| ![Fe de erratas](docs/img/erratas.png) | ![Adjudicaciones que llaman la atención](docs/img/atencion.png) |

## Arquitectura

```mermaid
flowchart LR
    A[Plataforma de Contratación<br/>ZIP con XML CODICE] -->|descarga incremental<br/>por ETag| B[(crudo<br/>ZIP tal cual)]
    B -->|Spark, por tandas<br/>idempotente| C[(bronce<br/>una fila por entry XML)]
    C -->|Spark + Python<br/>MERGE incremental| D[(plata<br/>versiones, expedientes,<br/>adjudicaciones, empresas)]
    D -->|Spark| E[(oro<br/>modelo en estrella<br/>SCD tipo 2)]
    E --> F{calidad}
    F -->|si pasa| G[JSON pequeños y<br/>fichero de búsqueda] --> H[Web estática<br/>GitHub Pages]
```

Todo corre en local dentro de un contenedor de Docker (Spark 4.3, Delta Lake 4.5, Java 17), así que no hace falta instalar Java en Windows. Coste: cero. No usa ningún servicio de pago y la web se publica en GitHub Pages.

| Capa | Tabla | Qué contiene |
|---|---|---|
| Crudo | `crudo/<fuente>/<periodo>.zip` | Los ZIP tal cual los publica Hacienda, con un manifiesto de ETag y tamaño |
| Bronce | `entradas` | Una fila por `<entry>` del ATOM: el XML sin tocar, su id y su fecha de versión |
| | `borrados` | Las marcas `<at:deleted-entry>` de expedientes retirados |
| Plata | `versiones` | Cada versión publicada de cada expediente, ya interpretada |
| | `expedientes` | El estado actual de cada expediente (MERGE: solo entra si es más reciente) |
| | `adjudicaciones` | Una fila por expediente, lote y adjudicatario |
| | `empresas` | Una fila por empresa tras unir NIF y variantes del nombre |
| | `lecturas_fallidas` | Entradas cuyo XML no se pudo leer (se guardan, no paran el proceso) |
| Oro | `hechos_adjudicacion` | Hechos: expediente × lote × adjudicatario |
| | `hechos_licitacion` | Hechos: un expediente |
| | `dim_organismo` | SCD tipo 2: una fila por cada versión de los datos de un órgano |
| | `dim_empresa`, `dim_fecha`, `dim_cpv`, `dim_territorio`, `dim_tipo_contrato`, `dim_procedimiento`, `dim_resultado`, `dim_estado`, `dim_tipo_organismo` | Dimensiones; las de códigos salen de las listas oficiales de CODICE |
| Calidad | `resultados` | Cada comprobación de cada ejecución |

## Los datos

Tres conjuntos de datos abiertos de la [Plataforma de Contratación del Sector Público](https://www.hacienda.gob.es/es-ES/GobiernoAbierto/Datos%20Abiertos/Paginas/LicitacionesContratante.aspx) (Ministerio de Hacienda):

| Fuente | Qué es |
|---|---|
| `perfiles` | Licitaciones publicadas en la Plataforma: Administración del Estado y la mayoría de ayuntamientos y entidades |
| `agregadas` | Licitaciones de las plataformas autonómicas que la Plataforma agrega (Cataluña, País Vasco, Madrid, Andalucía, Galicia, Navarra, La Rioja) |
| `menores` | Contratos menores |

Cada año cerrado viene en un ZIP anual y el año en curso en un ZIP por mes. Dentro hay cientos de ficheros ATOM con expedientes en **CODICE**, el XML oficial de contratación: muy anidado, con espacios de nombres y con una entrada nueva cada vez que el expediente cambia (anuncio, adjudicación, formalización…). Las listas de códigos (tipos de contrato, procedimientos, CPV, provincias NUTS) se bajan de la propia Plataforma a `semillas/`.

| | |
|---|---|
| ZIP descargados | 39 (2024, 2025 y los meses de 2026), **7,4 GB** |
| XML dentro | **84,5 GB**: 60,9 de perfiles, 15,6 de menores y 8,0 de agregadas |
| Entradas en bronce | 4.360.389 (4,9 GB en Delta con zstd) |
| Versiones distintas / expedientes | 4.250.126 / 2.260.695 |
| Adjudicaciones (expediente × lote × adjudicatario) | 2.507.407 |
| Empresas tras resolver entidades | 315.484 |
| Versiones de órganos en la SCD tipo 2 | 26.473 |

Tiempos en un portátil, con 6 núcleos y 9 GB para el contenedor: la descarga tarda 54 minutos (depende de la Plataforma), bronce unos 40 minutos (unos 35 MB/s de XML) y plata, oro, calidad y exportación 49 minutos. Una actualización mensual solo procesa el ZIP nuevo.

## Decisiones técnicas

- **Spark en Docker, no en Windows.** La imagen oficial de Spark trae Java y Hadoop. En Windows, Spark necesita binarios de terceros para escribir en disco.
- **El lago en un volumen de Docker.** Spark escribe miles de ficheros pequeños. Escribirlos en una carpeta de Windows a través de Docker era unas seis veces más lento que en un volumen (93 s frente a 15 s en la misma tanda). Los ZIP, que solo se leen una vez, sí están en una carpeta normal.
- **Bronce guarda el XML sin interpretar.** Si mañana hace falta un campo nuevo, se saca de bronce sin volver a descargar nada. Spark lee cada fichero con `</entry>` como separador de registros, así que reparte los ficheros grandes entre núcleos sin cargarlos enteros en memoria.
- **Carga idempotente.** Cada tanda de ficheros se escribe con `replaceWhere` sobre esos mismos ficheros, y los ya cargados con el mismo ETag se saltan. Si el proceso se corta, basta con repetirlo.
- **El XML se interpreta en Python dentro de Spark.** El lector XML de Spark no entiende los prefijos sin declarar de CODICE. El lector `codice.py` es una función pura que Spark reparte entre los núcleos con `mapPartitions` y que se puede probar con pytest sin Spark.
- **Plata incremental con MERGE.** Solo se interpretan las entradas de bronce cargadas desde la última ejecución. `expedientes` se actualiza con un `MERGE` de Delta que solo sustituye una fila si la versión nueva es más reciente.
- **SCD tipo 2 para los órganos.** Cada versión de un expediente trae los datos de su órgano en ese momento. De ese historial sale `dim_organismo`, con `valido_desde`, `valido_hasta` y `actual`, y cada adjudicación se une con la versión vigente el día en que se adjudicó.
- **Resolución de entidades.** El NIF se normaliza y se valida con su dígito de control. Si no hay NIF válido, se busca una empresa con NIF cuyo nombre normalizado coincida y sea la única; si no la hay, la empresa queda identificada por su nombre. El nombre normalizado no lleva tildes ni puntuación y la forma jurídica va abreviada: «Sociedad Limitada», «S.L.» y «SL» quedan iguales.
- **Memoria acotada.** Una entrada CODICE puede pesar casi 1 MB. El lector vectorizado de Parquet llegó a pedir 129 MB contiguos y se quedó sin memoria. Ahora los lotes de lectura son de 256 filas y plata se procesa ZIP a ZIP, de modo que el uso de memoria es el mismo con un mes de datos que con tres años.
- **Personas físicas anonimizadas.** Los autónomos aparecen con nombre y DNI en los datos públicos. Para este análisis no aportan nada, así que en oro se sustituyen por una clave opaca.

## Datos sucios que aparecieron

- **XML que el lector de Spark no entiende.** CODICE usa prefijos (`cbc:`, `cac:`) declarados solo en la cabecera del fichero ATOM, no en cada `<entry>`. Al leer las entradas por separado, el lector XML nativo de Spark devolvía nulos. Se quitan los prefijos y se interpreta en Python.
- **El mismo expediente, muchas veces.** Cada cambio de estado publica una entrada nueva, y los ZIP mensuales traen expedientes antiguos que se han actualizado. Las 4,36 millones de entradas son 2,26 millones de expedientes, y algunas versiones idénticas aparecen en dos ZIP distintos.
- **Una empresa, 311 nombres.** «Telefónica Soluciones de Informática y Comunicaciones de España» aparece escrita de 311 formas: con y sin tildes, «S.A.U.», «SAU», «Sociedad Anónima Unipersonal», con puntos sueltos. 110.536 empresas tienen al menos dos variantes y 7.071 tienen diez o más.
- **Una fuente entera que desaparecía.** Las plataformas autonómicas no rellenan la fecha de adjudicación, solo la de formalización del contrato. Al filtrar por fecha se perdían 192.000 adjudicaciones, entre ellas la mayoría de las de Cataluña y el País Vasco, y ninguna comprobación lo veía porque cada tabla estaba bien por separado. Ahora se usa la fecha de formalización si falta la otra, y una comprobación falla si alguna fuente no llega a los indicadores.
- **Acuerdos marco contados varias veces.** Cuando un acuerdo marco tiene 20 ganadores, muchos órganos ponen el importe total a cada uno: 900 M€ se convertían en 18.000 M€. Si lo que suman los ganadores de un lote no cabe en su presupuesto, el importe común se cuenta una vez y se reparte. Afecta a 5.382 lotes.
- **Rebajas del 99 %.** Algunos contratos se adjudican por precios unitarios o simbólicos, como 0,01 €, y parecían rebajas enormes. La rebaja solo se calcula con un ganador por lote y si el importe llega al 10 % del presupuesto. Con eso, la de los contratos con más de diez ofertas pasó del 59 % al 26 %.
- **Adjudicatarios sin NIF.** Unas 74.000 adjudicaciones vienen sin un NIF válido. La mitad se asigna a la única empresa con NIF cuyo nombre normalizado coincide; en el resto, la empresa queda identificada por su nombre.
- **Una UTE con el NIF de un socio.** El sistema de entrenamiento ITS-C del Ejército del Aire, 2.600 M€, lo ganó «UTE ITS-C», pero el anuncio trae el NIF de Airbus Defence and Space y parecía que lo ganaba Airbus sola. Pasaba en 2.540 adjudicaciones. Si el nombre es de una UTE, o de varias empresas a la vez, y el NIF no es de una UTE, gana la UTE: con su propio NIF si aparece en otro anuncio o, si no, con su nombre.
- **NIF de otra empresa.** En 733 adjudicaciones el nombre es, sin duda, el de una empresa y el NIF el de otra, o el del propio órgano. Manda el nombre, pero solo si esa pareja casi no se repite: un NIF con dos nombres suele ser una empresa que ha cambiado de nombre, como Cepsa y Moeve.
- **NIF de relleno.** `A00000000` o `XXXXXXXXX` pasaban por válidos (los ceros tienen bien el dígito de control) y juntaban a Urbaser, Dragados y Telefónica en una sola empresa. Ahora se descartan y cada una se identifica por su nombre.
- **El marco y sus contratos.** Un acuerdo marco se publica con su importe máximo y después cada contrato basado en él con el suyo. Sumar los dos cuenta el dinero dos veces: 21.277 M€ en 14.665 lotes. No hay un enlace entre ellos en los datos, así que si después se adjudica un contrato basado a un ganador del marco, solo se suma este último. Tiene que hacerlo el mismo órgano, u otro de la misma entidad para el mismo tipo de compra: en Málaga, el marco de las luces lo firma la Junta de Gobierno y los contratos, cada distrito. Algunos marcos no se declaran como tales y se reconocen por el título.
- **El mismo contrato, publicado dos veces.** Cuando un ministerio compra a través de la central de compras del Estado, muchas veces lo publican los dos, cada uno con su número de expediente. Otros órganos publican dos veces el mismo anuncio. Son 1.662 adjudicaciones por 374 M€ que se cuentan una vez: se reconocen por el mismo ganador, el mismo importe al céntimo y fechas próximas o el mismo expediente. Si hay duda, se dejan las dos.
- **Importes con IVA en la casilla sin IVA.** En 11.554 adjudicaciones el importe «sin IVA» es, al céntimo, el presupuesto con IVA. Se señalan, pero no se corrigen: el importe se queda como lo publicó el órgano.
- **Autónomos difíciles de reconocer.** Unos 12.200 adjudicatarios tienen nombre de persona, pero vienen sin NIF, con uno mal escrito o con uno extranjero, y alguno lleva el DNI dentro del nombre. Se anonimizan igual que los que traen DNI, y los DNI escritos en los textos se borran. La regla se apoya en los nombres de pila más frecuentes, así que alguno poco común puede escaparse.
- **Nombres de relleno.** Hay adjudicatarios llamados literalmente «Empresa B…». Si la misma clave tiene también un nombre real, se usa el real.
- **Importes imposibles.** 1.244 adjudicaciones tienen un importe que no puede ser: más de cinco veces el presupuesto y el valor estimado (diez en ventas y concesiones, donde se puja al alza), o más de 1.000 M€ sin presupuesto. Se marcan y no entran en los totales. Comparar también con el valor estimado evita descartar contratos correctos en los que el presupuesto es de un año y el importe de toda la duración. Ninguno se corrige, ni siquiera los que son cien veces el presupuesto exacto: la web los enseña como erratas, con la prueba al lado. El mejor es el de El Viso del Alcor, que escribió en el precio el código CPV del contrato: 71.540.000 €.
- **Contratos «menores» en el límite o por encima.** 11.419 contratos menores de servicios y suministros declaran 15.000 € o más y 292 obras, 40.000 € o más. Se cuentan como menores, porque es el procedimiento que declara el órgano, y no entran en el cálculo de cuántos quedan justo por debajo. Por encima de 60.500 € (el límite de investigación con IVA) ya no pueden serlo. Las obras de emergencia publicadas así se dejan como las declaró el órgano; el resto, erratas o listados de un trimestre entero en una sola entrada, queda fuera de las sumas.
- **«265 ofertas».** Algunos órganos ponen el número de líneas del pedido donde va el de empresas. Otros declaran 833 o 900 para pedidos de unos miles de euros. Se dejan como están y por eso la competencia se mide por tramos, no con la media.
- **Rebajas negativas.** Al dejar los importes como se publican, los contratos adjudicados por encima de su presupuesto hundían la rebaja media hasta el −9.800 %. Una oferta no puede superar el presupuesto, así que esas filas no miden ninguna rebaja: se excluyen, y una comprobación para el proceso si vuelve a salir una imposible.
- **126 órganos que se llaman «Alcaldía».** Y 196 que se llaman «Pleno». Las plataformas autonómicas no traen identificador ni NIF del órgano, así que la clave se construye con el nombre más sus órganos superiores. En la web, los nombres repetidos llevan entre paréntesis de quién dependen.
- **Jerarquías al revés.** Los órganos superiores vienen anidados del más cercano al más general: la alcaldía dentro del ayuntamiento, este dentro de «Entidades locales» y así hasta «Sector Público». Se recorre la cadena y se invierte para leerla de lo general a lo concreto.
- **Cambios falsos en la SCD tipo 2.** Las versiones de un expediente no siempre traen todos los datos del órgano. Comparando versión a versión, cada hueco parecía un cambio. Se hace una foto diaria por órgano con el valor más repetido y los huecos se rellenan con el último valor conocido.
- **Un error propio cazado por la calidad.** `xxhash64(NULL)` en Spark no da nulo: da 42. Las adjudicaciones desiertas, que no tienen empresa, apuntaban todas a una empresa inexistente con clave 42. La comprobación de integridad referencial falló con 1.509 filas antes de exportar nada.
- **Fechas imposibles.** 5.060 adjudicaciones están fechadas antes del año 2000 o más de un año en el futuro. Se avisa, pero no se corrigen; la web solo usa las que caen entre enero de 2024 y el último mes descargado.
- **CPV que no encajan.** Contratos de suministro eléctrico clasificados como «servicios de arquitectura», por ejemplo. Se usa el CPV tal cual viene.
- **Ficheros vacíos.** 261 ficheros ATOM no traen ninguna entrada y se volvían a cargar en cada ejecución. Ahora hay una tabla de control de ficheros cargados.

## La caja de preguntas

Entiende preguntas como «¿quién gana más contratos de limpieza en Sevilla?», «obras de más de 20 millones» o, a continuación, «¿y en 2025?», y contesta con una frase, las cinco empresas u organismos con más importe y los contratos, cada uno con el enlace a su ficha oficial. También explica los conceptos de la web, como qué es un contrato menor.

No usa ninguna API ni ningún modelo de lenguaje. Son reglas en JavaScript (`web/buscador.js`) que separan lo que se pregunta (quién gana, quién adjudica, cuánto, cuál es el mayor) de los filtros (palabras, años, importes, una sola oferta) y tienen en cuenta sinónimos y palabras en catalán y gallego. Como GitHub Pages no tiene base de datos, Spark exporta 171.879 contratos en un fichero por columnas con diccionarios, de 10 MB comprimido, que el navegador descarga con la primera pregunta. La búsqueda corre en un *web worker* y suele tardar menos de medio segundo.

Tiene límites: solo están los contratos no menores desde 100.000 €, busca palabras y no significados, y si una combinación no existe prueba a quitar una palabra y lo dice.

## Calidad de datos

`calidad.py` ejecuta 27 comprobaciones después de cada carga:
- **Nivel error.** Si falla una, no se exporta nada: claves únicas, integridad referencial entre hechos y dimensiones, que cada órgano tenga una sola versión vigente y no haya huecos ni solapes entre versiones, importes negativos, entradas ilegibles, que ninguna fuente desaparezca por el camino, que ningún importe se cuente dos veces en un mismo lote, que ninguna UTE quede a nombre de un socio y que no haya rebajas imposibles.
- **Nivel aviso.** Solo se apuntan: NIF inválidos, fechas imposibles, CPV o provincias desconocidos, importes absurdos, contratos publicados dos veces, erratas demostrables y ganadores cuyo NIF no es el suyo.

El resultado de cada ejecución se guarda en una tabla Delta y la última aparece en el anexo de la web. Además, `tests/` tiene pruebas del lector de CODICE, de la validación de NIF, de la descarga y de cómo entiende las preguntas la web, que se ejecutan en GitHub Actions. Las del reparto de importes entre ganadores necesitan Spark y se pasan en local con `.\run.ps1 tests`.

## Cómo ejecutarlo

Requisitos: Docker Desktop y unos 10 GB libres para los ZIP más el lago.

```powershell
copy .env.ejemplo .env        # y pon en CRUDO la carpeta para los ZIP
.\run.ps1 construir           # imagen de Spark + Delta (una vez)
.\run.ps1 descargar           # ZIP de 2024 en adelante; repetirlo solo baja lo nuevo
.\run.ps1 todo                # bronce, plata, oro, calidad y exportar
.\run.ps1 web                 # http://localhost:8503
```

Otros pasos: `.\run.ps1 tests`, `.\run.ps1 sql "select … from oro_hechos_adjudicacion"` para consultar cualquier tabla del lago, y `.\run.ps1 semillas` para volver a bajar las listas de códigos. Cada mes se publica un ZIP nuevo: `descargar` y `todo` lo incorporan sin reprocesar lo anterior.

## Estructura del repositorio

```
├── docker/Dockerfile          Spark 4.3 + Delta Lake 4.5
├── docker-compose.yml         contenedor de trabajo y volumen del lago
├── run.ps1                    atajos para Windows
├── src/contratos/
│   ├── descarga.py            ZIP nuevos o cambiados (ETag) y manifiesto
│   ├── bronce.py              ZIP -> Delta, por tandas e idempotente
│   ├── codice.py              lector de una entrada CODICE (Python puro)
│   ├── nif.py                 NIF, CIF, NIE y nombres de empresa
│   ├── plata.py               versiones, MERGE de expedientes, adjudicaciones, empresas
│   ├── oro.py                 modelo en estrella y SCD tipo 2
│   ├── calidad.py             comprobaciones de calidad
│   ├── exportar.py            indicadores en JSON para la web
│   ├── buscador.py            fichero de contratos para la caja de preguntas
│   └── semillas.py            listas de códigos oficiales
├── semillas/                  CSV de tipos, procedimientos, CPV, NUTS…
├── tests/                     pytest y node --test
├── web/                       la web estática, buscador.js, sus datos y los casos revisados a mano (casos.json)
└── .github/workflows/         tests y publicación en GitHub Pages
```

## Limitaciones

- Solo entra lo publicado en la Plataforma o en las plataformas que agrega. Algunos organismos publican sus contratos menores en otros sitios.
- La provincia es la del lugar de ejecución que declara el órgano. Muchos contratos no la indican o ponen solo la comunidad.
- Los importes son de adjudicación, sin IVA. No incluyen modificaciones ni prórrogas posteriores. En los acuerdos marco el importe es el máximo previsto, no lo que se acaba gastando, y si es común a varios ganadores se reparte entre ellos porque no se sabe cuánto hará cada uno. Si después aparecen contratos basados en él, se suman esos.
- Los casos de `casos.json` se revisaron a mano el 22 de diciembre de 2026 y no se actualizan solos.
- La Plataforma del Estado no permite capturas automáticas, así que sus fichas se transcriben. Las de Cataluña, el País Vasco y Madrid son capturas.
- Quedan fuera 24.604 adjudicaciones, casi todas de plataformas autonómicas, que no traen ninguna fecha. Suman 16.200 M€.
- Los datos dicen qué órgano adjudicó cada contrato, pero no qué persona firmó. Suele constar en la resolución enlazada desde la ficha oficial.
- Madrid concentra el 29 % del importe, en parte porque muchos contratos de ámbito estatal declaran Madrid como lugar de ejecución.
- La concentración alta no significa que un órgano haga algo mal: hay productos que solo vende una empresa.
