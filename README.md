# Lago de datos de riesgo de crédito sobre Azure Data Lake Storage Gen2

> **Resultado verificado:** sobre la cartera real de LendingClub (50,000 préstamos), EAD **$721,548,750** y pérdida esperada **$92,217,618.26** — PD observada 19.41%, morosidad 2.31%. 30 pruebas en verde, sin suscripción de Azure.

Un lago chico y honesto: guarda una cartera de créditos por zonas,
revisa que los datos tengan sentido, calcula las métricas de riesgo
que un analista miraría cada mañana y las deja guardadas como blobs.
Corre en modo local, sin suscripción de Azure, y trae un falso en
memoria para que las pruebas no necesiten red ni cuenta.

## El problema que resuelve

Una cartera de crédito es, en el fondo, un sistema de muchas partes:
cada crédito tiene una exposición (EAD), una probabilidad de impago
(PD) y una pérdida dado el impago (LGD). Lo que importa no es ningún
crédito aislado, sino los promedios pesados del conjunto: cuánto
dinero hay expuesto en total, cuánta pérdida se espera en promedio y
dónde se concentra el riesgo. Eso es lo que calcula este pipeline, y
lo que guarda el lago, zona por zona.

Y el lago importa porque es donde vive el dato en una empresa real:
no en el disco de una laptop, sino en un almacenamiento central al
que llegan muchos procesos y del que leen tableros, modelos y otros
ETL. ADLS Gen2 es ese almacenamiento en Azure — Blob Storage con el
sistema de archivos jerárquico activado — y aquí es el protagonista:
todo lo que el pipeline escribe y lee pasa por él (o por un falso
que se comporta igual).

## Datos

`data/lendingclub_sample.csv` es la cartera real de LendingClub, la
misma que usan los demás proyectos de crédito del portafolio. Son
**50,000 préstamos personales reales, originados entre julio de
2007 y marzo de 2018**, con su desenlace observado: no son
probabilidades inventadas, son préstamos que ya impagaron o ya se
pagaron. Esa es la diferencia con la cartera sintética anterior (24
créditos, EAD $17,955,000 y pérdida esperada $358,595): aquellas
cifras eran un ejemplo; estas son medidas.

**Procedencia.** Dataset `zyplai/stabilization-uplift` de Hugging
Face, archivo `lending_club/train.parquet` (subconjunto documentado
de los datos originales de LendingClub):
<https://huggingface.co/datasets/zyplai/stabilization-uplift/resolve/main/lending_club/train.parquet>.
Descargado el 4 de diciembre de 2026. Tamaño 7,116,352 bytes.
SHA-256
`5780cb1819e822325946db81ad2280e6bbab92c1c0412e9ac4d5f234d4eb69ab`.
50,000 préstamos × 112 columnas. El archivo completo de LendingClub
2007–2018 (~1.67 GB, ~2 millones de préstamos) no se descargó; este
split de 50k es la cartera compartida por toda la columna de crédito.

**Criterio de la muestra.** Los 50,000 préstamos del split, sin
muestreo adicional y sin semilla: no hay azar que reproducir, el
archivo entero es la cartera. El parquet no trae identificador de
préstamo, así que se asigna `LC-000001` … `LC-050000` en el orden
del archivo (determinista). El generador reproducible está en
`scripts/build_lendingclub_sample.py` (necesita pandas y pyarrow;
el pipeline en sí sigue en stdlib, sin pandas ni Spark).

**Mapeo al esquema del pipeline.** El pipeline sigue recibiendo las
mismas seis columnas; lo que cambia es de dónde sale cada una:

| Columna     | Origen en LendingClub y por qué                               |
|-------------|---------------------------------------------------------------|
| id_credito  | `LC-000001` … `LC-050000`, en orden de archivo (sin id real)  |
| segmento    | `grade` (A–G): el grado con el que LendingClub ya ordenaba el riesgo |
| ead         | `funded_amnt`, lo financiado, en dólares (todos > 0, sin nulos) |
| pd          | tasa de impago observada del grado (ver calibración abajo)     |
| lgd         | pérdida de principal realizada del grado (ver calibración)     |
| estatus     | `loan_status`: vigente / vencido / castigado (ver abajo)       |

**Calibración de PD y LGD.** LendingClub no publica una
probabilidad por préstamo: publica el desenlace. Así que la PD y la
LGD se calibran por grado sobre los 50,000 préstamos, como una tabla
de mortalidad: cada préstamo hereda la tasa observada de su grado.
Impago = `loan_status` en {Charged Off, Default} (incluidos los 21
"Does not meet the credit policy, Status:Charged Off").

| Grado | Préstamos | PD observada | LGD realizada | FICO mediano |
|-------|-----------|--------------|---------------|--------------|
| A     | 8,679     | 6.01%        | 51.22%        | 720          |
| B     | 14,483    | 12.82%       | 56.56%        | 690          |
| C     | 14,209    | 21.91%       | 61.48%        | 680          |
| D     | 7,489     | 29.48%       | 64.96%        | 680          |
| E     | 3,626     | 37.23%       | 68.00%        | 675          |
| F     | 1,166     | 42.88%       | 72.60%        | 675          |
| G     | 348       | 43.97%       | 72.86%        | 675          |

Las dos columnas crecen con el grado, como deben: el grado no es
una etiqueta, es un ordenamiento de riesgo que el propio mercado
ya cobraba en la tasa (interés mediano: A 7.26%, G 27.31%). La LGD
es la pérdida de principal realizada entre los castigados del
grado: (funded_amnt − total_rec_prncp − recoveries) / funded_amnt,
o sea, de cada dólar prestado a un préstamo que terminó castigado,
qué fracción no volvió ni con pagos ni con cobranza.

**Estatus: tres, no dos.** En una cartera real el atraso y el
impago son cosas distintas, y mezclarlos miente: vigente = Fully
Paid (39,320 préstamos); vencido = Late (16-30 días), Late
(31-120 días) o In Grace Period (977) — la morosidad viva, que
todavía puede curarse; castigado = Charged Off o Default (9,703).
La morosidad del resumen solo cuenta lo vencido; lo castigado ya
no es morosidad, es pérdida realizada, y vive en su propio renglón
del Oro.

**Cifras verificadas** (las calcula el pipeline; `make run` las
reproduce):

| Métrica | Valor |
|---------|-------|
| Préstamos | 50,000 |
| EAD total (funded_amnt) | $721,548,750 |
| Pérdida esperada (EAD × PD × LGD) | $92,217,618.26 |
| PD observada (impagos / total) | 19.41% (9,703) |
| PD ponderada por EAD | 20.29% |
| Morosidad (EAD vencida / EAD) | 2.31% ($16,637,050) |
| Cartera castigada (EAD) | 20.71% ($149,439,825) |
| Pérdida de principal realizada | $94,149,897.03 |
| Segmento dominante (pérdida esperada) | C, 29.5% |
| Peso de la cola (PD ≥ 10%) | 96.0% de la pérdida esperada |

La comprobación que cierra el círculo: la pérdida esperada del
modelo ($92.2M) es el 97.9% de la pérdida de principal realizada
($94.1M). Si la calibración por grado estuviera mal, esos dos
números no se parecerían; se parecen porque la PD y la LGD por
grado son las tasas que de verdad se observaron. La diferencia
restante es esperable: la esperada es un valor ex ante (lo que se
esperaba perder) y la realizada es ex post (lo que se perdió), y
ninguna de las dos es la otra.

**Limitación honesta.** Son préstamos personales sin garantía: no
hay colateral, así que no hay LTV ni UPB hipotecario (eso vive en
el proyecto de vivienda, no aquí). El score es FICO por rango, no
exacto. Y es un split de 50k, no la población completa de
LendingClub 2007–2018: las tasas son las del split, no las del
universo.

## Arquitectura por zonas (Bronce → Plata → Oro)

El lago está organizado en tres zonas, como un yacimiento
estratificado: cada zona es un estado de los datos y solo se llega
a la siguiente pasando por la anterior. La regla es simple — una
zona no lee nunca de una zona superior, solo de la inmediata
inferior.

```
data/lendingclub_sample.csv
        │  to_bronze: lectura con esquema fijo, sin tocar nada
        ▼
┌─ BRONCE ─────────────────────────────────────────────┐
│ bronze/cartera_cruda.csv                             │
│ Los datos tal como llegan. Si una fila viene rota,   │
│ aquí se guarda igual: el Bronce preserva, no juzga.  │
└───────────────────────────┬────────────────────────────┘
                            │  to_silver: validación (la compuerta)
                            │  si falla, se aborta (código 3) y no se
                            │  escribe nada en Plata ni en Oro
                            ▼
┌─ PLATA ──────────────────────────────────────────────┐
│ silver/cartera_limpia.csv                            │
│ Limpios y validados: sin nulos, PD/LGD en [0,1],     │
│ EAD > 0, estatus conocidos, sin duplicados. Además    │
│ enriquecidos: perdida_esperada = EAD x PD x LGD y    │
│ buckets de PD.                                        │
└───────────────────────────┬────────────────────────────┘
                            │  to_gold: agregaciones
                            ▼
┌─ ORO ────────────────────────────────────────────────┐
│ gold/resumen_cartera.csv     (una fila: todo)        │
│ gold/resumen_segmento.csv    (por segmento)          │
│ gold/resumen_estatus.csv     (vigente / vencido)     │
│ gold/resumen_buckets_pd.csv  (por bucket de PD)      │
│ Listos para el negocio: es lo que leen el tablero y  │
│ las consultas (ver `queries`).                       │
└──────────────────────────────────────────────────────┘
```

El contenedor del lago se llama `credit-risk` por defecto. En el
backend local, el lago es el directorio `lake/` del proyecto; en
Azure, es el contenedor del mismo nombre en la cuenta de
almacenamiento.

## Las tres capas del proyecto

Bronce → Plata → Oro es el flujo de los datos; estas tres capas son
la arquitectura del proyecto (y son las que mandan sobre quién puede
llamar a quién):

- **Capa del cliente (presentación)** — `lake.py`, `fakes.py`,
  `cli.py`, `run_lake.py`: lo que el usuario corre y lo que habla
  con el lago. El cliente no decide qué es una fila válida ni
  cuánto vale la pérdida esperada.
- **Capa de reglas de negocio** — `etl.py`: la validación, el
  enriquecimiento (pérdida esperada = EAD x PD x LGD, buckets de
  PD) y los agregados Oro. No depende del almacenamiento: las reglas
  corren igual contra Azure, contra un directorio local o contra un
  falso en memoria (hay una prueba que lo comprueba con el SDK de
  Azure bloqueado).
- **Capa de consultas o análisis** — `queries.py`: preguntas sobre
  el Oro ya calculado (qué fracción de la pérdida vive en la cola,
  qué segmento domina, el resumen ejecutivo). Se corre sola:
  `python -m azure_lake.queries lake/gold`.

Las pruebas de `tests/test_layers.py` verifican que las capas no se
mezclen (análisis estático de imports) además del contrato
Bronce → Plata → Oro.

La pérdida esperada es el valor esperado de la pérdida, en el
sentido literal de la probabilidad: si el crédito impaga
(probabilidad PD), se pierde la fracción LGD de lo expuesto (EAD).
Y la PD ponderada no es el promedio de las PD: cada crédito pesa lo
que pesa su exposición, como un centro de masa.

## Cómo correrlo

Requisitos: Python 3.10+ y las dependencias de `requirements.txt`.
Sin suscripción de Azure, sin cuenta, sin red:

```bash
make venv            # crea .venv e instala dependencias
make test            # corre todas las pruebas (30, sin Azure)
make run             # corre el pipeline contra el lago local (lake/)
python -m azure_lake.queries lake/gold   # resumen ejecutivo
```

Otras formas, todas equivalentes:

```bash
python -m azure_lake.cli --input data/lendingclub_sample.csv
python run_lake.py
```

Códigos de salida: 0 = bien, 2 = argumentos mal, 3 = la cartera no
pasó la validación, 1 = cualquier otro error.

## Apuntando a un ADLS Gen2 real

El backend local es para desarrollar; el lago real es una cuenta de
Azure con Data Lake Storage Gen2 (Blob Storage con el sistema de
archivos jerárquico activado). Para apuntar ahí no se cambia código,
solo configuración:

```bash
# 1. Crea la cuenta y el contenedor (una vez, en el portal o con az CLI):
az storage account create --name micuenta --resource-group mi-rg \
  --sku Standard_LRS --kind StorageV2 --hierarchical-namespace true
az storage container create --name credit-risk --account-name micuenta

# 2. Autenticación: cadena de conexión, o cuenta + clave.
export AZURE_LAKE_BACKEND=adls
export AZURE_STORAGE_CONTAINER=credit-risk
export AZURE_STORAGE_CONNECTION_STRING='DefaultEndpointsProtocol=https;AccountName=micuenta;AccountKey=...;EndpointSuffix=core.windows.net'
# ... o, en vez de la cadena:
# export AZURE_STORAGE_ACCOUNT=micuenta
# export AZURE_STORAGE_KEY='...'

# 3. Corre igual que en local:
make run-adls
```

Notas que importan:

- **La cadena de conexión y la clave son secretos**: van en
  variables de entorno (o en un gestor de secretos), nunca en el
  código ni en Git. En producción lo correcto es una identidad
  administrada o un principal de servicio con permisos solo sobre
  ese contenedor, no la clave de la cuenta.
- **Las rutas son `abfss://`**: el cliente acepta
  `abfss://credit-risk@micuenta.dfs.core.windows.net/gold/resumen_cartera.csv`,
  la URL HTTPS del blob, o la ruta relativa (`gold/...`) con el
  contenedor del cliente. Las tres llegan al mismo blob.
- **Sin cuenta no hay forma de probarlo de verdad**: las pruebas
  usan el falso en memoria y el backend local. Lo que sí está
  probado es que el código que habla con Azure solo se importa
  cuando se pide el backend `adls`, y que el resto del proyecto no
  depende del SDK.

## Pruebas

```bash
make test             # 30 pruebas: 12 de reglas + 11 del lago, el
                      # pipeline y las consultas + 3 de capas + 4 del CLI
```

Las pruebas verifican que la muestra se lea (50,000 préstamos en
7 grados), que la validación atrape PD fuera de rango, ids
duplicados y estatus desconocidos, que las cifras sean exactas
(EAD $721,548,750, pérdida esperada $92,217,618.26, PD ponderada
20.29%, morosidad 2.31%), que la PD crezca con el grado (A 6.01%
… G 43.97%), que vencido y castigado no se mezclen (977 vencidos
contra 9,703 castigados), que los segmentos sumen al total y que
el pipeline aborte con datos rotos en vez de inventar números.
También que cada zona cumpla su contrato: el Bronce preserva lo
crudo sin juzgarlo, la Plata no deja pasar filas inválidas y el
Oro reproduce las cifras conocidas. Y que las reglas y el lago
local funcionen con el SDK de Azure bloqueado.

## Qué demuestra este proyecto

- **Azure Data Lake Storage Gen2**: zonas Bronce/Plata/Oro como
  prefijos de blobs, rutas `abfss://`, contenedores, y el SDK
  `azure-storage-blob` (subida, bajada, listado, existencia).
- **Diseño para probar sin la nube**: backend local en disco y un
  falso en memoria con la misma interfaz; el pipeline no distingue
  entre los tres.
- **Python**: reglas en stdlib (sin pandas ni Spark: el cálculo es
  chico y la dependencia no se justifica), CLI con códigos de salida
  como contrato, y pruebas que verifican estructura además de
  números.
- **SQL**: las métricas son agregaciones (sumas ponderadas,
  `groupBy`) que en un motor SQL se escribirían igual.

## Limitaciones

- Es un pipeline por lotes sobre un CSV de 50,000 préstamos
  reales, no un pipeline en streaming ni un clúster.
- No hay modelo de PD ni de LGD por préstamo: las probabilidades
  son las tasas observadas por grado (A–G), calibradas sobre la
  misma cartera. Calcular un score por préstamo sería otro proyecto.
- Los préstamos son personales sin garantía: no hay LTV ni UPB
  hipotecario, y el FICO es por rango, no exacto.
- Es el split train de 50k de LendingClub 2007–2018, no la
  población completa: las tasas son las del split.
- El ETL no inventa datos: si la cartera no pasa la validación,
  aborta.
- El backend ADLS no se probó contra una cuenta real (no hay
  suscripción): está probado el código que lo rodea, no la red.

## Autor

Wembley Emmanuel Ibarra Tepato — noviembre 2026.

## Licencia

MIT.


---

## Contacto

¿Tienes una cartera de crédito y necesitas medir su riesgo? Ofrezco diagnóstico de riesgo de crédito y tableros Power BI para cajas populares, SOFOMs y fintechs: wembleibarra@gmail.com · [LinkedIn](https://www.linkedin.com/in/wembley-ibarra) · [github.com/Wembley003](https://github.com/Wembley003)
