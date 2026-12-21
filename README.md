# Boletín de la Contratación Pública

**¿Quién gana los contratos del sector público en España?** Pipeline de datos que descarga todas las licitaciones y contratos menores que publica la Plataforma de Contratación del Sector Público, los procesa con **Apache Spark** y **Delta Lake** y publica los resultados en una web con forma de boletín oficial.

**Web:** https://rubenx1303.github.io/contratos-publicos/

![Portada y resumen del boletín](docs/img/resumen.png)

## Qué responde

- **Quién se lleva el dinero.** Las empresas que más importe reciben, después de unificar las distintas formas en que aparece escrita cada una.
- **Qué órganos dependen de un proveedor.** Índice de concentración (Herfindahl-Hirschman) de cada órgano de contratación.
- **Cuánta competencia hay.** Cuántos contratos se adjudican con una sola oferta y cuánto más se paga entonces.
- **El umbral del contrato menor.** Los contratos menores se adjudican sin concurso si no pasan de 15.000 € (servicios y suministros) o 40.000 € (obras). La pregunta es si se amontonan justo por debajo de esos límites.
- **Contratos menores repetidos.** Mismo órgano, misma empresa, mismo año y mismo tipo de prestación, sumando más que el límite.

## Lo que sale

Datos de enero de 2024 a noviembre de 2026:

| | |
|---|---|
| Contratos y lotes adjudicados | **1.962.471**, por **213.400 M€** sin IVA |
| Adjudicatarios distintos | 272.795 empresas y autónomos |
| Órganos de contratación | 12.292 |
| Contratos menores | 1.418.915, por 6.230 M€ |
| Contratos no menores con **una sola oferta** | **43 %** |
| Rebaja sobre el presupuesto con una oferta / con más de diez | **5,4 %** / **58,9 %** |
| Procedimiento negociado sin publicidad | 90 % con una sola oferta, 38.000 M€ |
| Servicios menores en el último 5 % antes de 15.000 € | **3,3 veces** más que en el 5 % anterior |
| Obras menores en el último 5 % antes de 40.000 € | **3,5 veces** más que en el 5 % anterior |
| Menores repetidos (mismo órgano, empresa, año y objeto, por encima del límite) | 12.097 casos, 103.278 contratos, 638 M€ |
| Órganos con gasto muy concentrado (índice > 2.500) | 275 de 3.536 |

![El umbral del contrato menor](docs/img/umbral-menor.png)

| | |
|---|---|
| ![Adjudicatarios](docs/img/adjudicatarios.png) | ![Concentración](docs/img/concentracion.png) |
| ![Competencia](docs/img/competencia.png) | ![Territorio y sectores](docs/img/territorio.png) |

## Arquitectura

```mermaid
flowchart LR
    A[Plataforma de Contratación<br/>ZIP con XML CODICE] -->|descarga incremental<br/>por ETag| B[(crudo<br/>ZIP tal cual)]
    B -->|Spark, por tandas<br/>idempotente| C[(bronce<br/>una fila por entry XML)]
    C -->|Spark + Python<br/>MERGE incremental| D[(plata<br/>versiones, expedientes,<br/>adjudicaciones, empresas)]
    D -->|Spark| E[(oro<br/>modelo en estrella<br/>SCD tipo 2)]
    E --> F{calidad}
    F -->|si pasa| G[JSON pequeños] --> H[Web estática<br/>GitHub Pages]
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
| Adjudicaciones (expediente × lote × adjudicatario) | 2.508.939 |
| Empresas tras resolver entidades | 313.787 |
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
- **Una empresa, 327 nombres.** «Telefónica Soluciones de Informática y Comunicaciones de España» aparece escrita de 327 formas: con y sin tildes, «S.A.U.», «SAU», «Sociedad Anónima Unipersonal», con puntos sueltos. 110.567 empresas tienen al menos dos variantes y 7.160 tienen diez o más.
- **Adjudicatarios sin NIF.** 26.602 solo vienen con nombre. 3.903 con un NIF mal escrito se recuperan porque su nombre normalizado coincide con el de una única empresa con NIF válido.
- **Autónomos sin NIF.** Unos 10.800 adjudicatarios sin NIF o con NIF inválido tienen nombre de persona («nombre de pila + apellidos», sin forma jurídica). Se anonimizan igual que los que traen DNI.
- **Nombres de relleno.** Hay adjudicatarios llamados literalmente «Empresa B…». Si la misma clave tiene también un nombre real, se usa el real.
- **Importes imposibles.** 987 adjudicaciones superan diez veces su presupuesto, o 1.000 M€ sin presupuesto conocido. Por ejemplo, un expediente de la Junta de Contratación Centralizada del Estado por 3.400 M€ con presupuesto 0. Se marcan como sospechosas y no entran en los totales.
- **Contratos «menores» por encima del límite.** 10.735 contratos menores de servicios declaran más de 15.000 € y 272 obras menores más de 40.000 €. Se cuentan como menores, porque es el procedimiento que declara el órgano, y no entran en el cálculo de cuántos quedan justo por debajo del límite.
- **288 órganos que se llaman «Alcaldía».** O «Pleno», o «Presidencia». Las plataformas autonómicas no traen identificador ni NIF del órgano, así que la clave se construye con el nombre más sus órganos superiores.
- **Jerarquías al revés.** Los órganos superiores vienen anidados del más cercano al más general: la alcaldía dentro del ayuntamiento, este dentro de «Entidades locales» y así hasta «Sector Público». Se recorre la cadena y se invierte para leerla de lo general a lo concreto.
- **Cambios falsos en la SCD tipo 2.** Las versiones de un expediente no siempre traen todos los datos del órgano. Comparando versión a versión, cada hueco parecía un cambio. Se hace una foto diaria por órgano con el valor más repetido y los huecos se rellenan con el último valor conocido.
- **Un error propio cazado por la calidad.** `xxhash64(NULL)` en Spark no da nulo: da 42. Las adjudicaciones desiertas, que no tienen empresa, apuntaban todas a una empresa inexistente con clave 42. La comprobación de integridad referencial falló con 1.509 filas antes de exportar nada.
- **Fechas imposibles.** 5.013 adjudicaciones están fechadas antes del año 2000 o más de un año en el futuro. Se avisa, pero no se corrigen; la web solo usa adjudicaciones con fecha hasta hoy.
- **CPV que no encajan.** Contratos de suministro eléctrico clasificados como «servicios de arquitectura», por ejemplo. Se usa el CPV tal cual viene.
- **Ficheros vacíos.** 261 ficheros ATOM no traen ninguna entrada y se volvían a cargar en cada ejecución. Ahora hay una tabla de control de ficheros cargados.

## Calidad de datos

`calidad.py` ejecuta 16 comprobaciones después de cada carga:
- **Nivel error.** Si falla una, no se exporta nada: claves únicas, integridad referencial entre hechos y dimensiones, que cada órgano tenga una sola versión vigente y no haya huecos ni solapes entre versiones, importes negativos, entradas ilegibles.
- **Nivel aviso.** Solo se apuntan: NIF inválidos, fechas imposibles, CPV o provincias desconocidos, importes absurdos.

El resultado de cada ejecución se guarda en una tabla Delta y la última aparece en el anexo de la web. Además, `tests/` tiene pruebas unitarias del lector de CODICE, de la validación de NIF y de la descarga, que se ejecutan en GitHub Actions.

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
│   └── semillas.py            listas de códigos oficiales
├── semillas/                  CSV de tipos, procedimientos, CPV, NUTS…
├── tests/                     pytest
├── web/                       la web estática y sus datos/*.json
└── .github/workflows/         tests y publicación en GitHub Pages
```

## Limitaciones

- Solo entra lo publicado en la Plataforma o en las plataformas que agrega. Algunos organismos publican sus contratos menores en otros sitios.
- La provincia es la del lugar de ejecución que declara el órgano. Muchos contratos no la indican o ponen solo la comunidad.
- Los importes son de adjudicación, sin IVA. No incluyen modificaciones ni prórrogas posteriores. En los acuerdos marco el importe es el máximo previsto, no lo que se acaba gastando.
- Madrid concentra el 37 % del importe porque muchos contratos de ámbito estatal declaran Madrid como lugar de ejecución.
- La concentración alta no significa que un órgano haga algo mal: hay productos que solo vende una empresa.
