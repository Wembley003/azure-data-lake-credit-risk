# Lago de datos de riesgo de crédito sobre Azure Data Lake Storage Gen2

> **Resultado verificado:** sobre la cartera de ejemplo (24 créditos), EAD **$17,955,000** y pérdida esperada **$358,595** — las mismas cifras que el ETL de Spark y el agente de crédito. 28 pruebas en verde, sin suscripción de Azure.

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

`data/portfolio_sample.csv` es la misma cartera de ejemplo del
proyecto `credit-risk-agent-adk` y del ETL de Spark (24 créditos en
4 segmentos: Hipotecario, PyME, Consumo y Tarjeta). No es un invento
nuevo: es la cartera con la que ya se verificaron los otros
proyectos, así que las cifras tienen que coincidir con las suyas —
EAD total $17,955,000 y pérdida esperada $358,595 — y si no
coinciden, algo está mal en el pipeline. Esa es la gracia de
reutilizar los mismos datos: hay un número contra el que contrastar.

| Columna     | Qué es                                                     |
|-------------|------------------------------------------------------------|
| id_credito  | identificador del crédito                                  |
| segmento    | Hipotecario, PyME, Consumo o Tarjeta                       |
| ead         | exposición en caso de impago, en pesos                     |
| pd          | probabilidad de impago (0 a 1)                             |
| lgd         | pérdida dado el impago, como fracción (0 a 1)              |
| estatus     | vigente o vencido                                          |

## Arquitectura por zonas (Bronce → Plata → Oro)

El lago está organizado en tres zonas, como un yacimiento
estratificado: cada zona es un estado de los datos y solo se llega
a la siguiente pasando por la anterior. La regla es simple — una
zona no lee nunca de una zona superior, solo de la inmediata
inferior.

```
data/portfolio_sample.csv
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
make test            # corre todas las pruebas (28, sin Azure)
make run             # corre el pipeline contra el lago local (lake/)
python -m azure_lake.queries lake/gold   # resumen ejecutivo
```

Otras formas, todas equivalentes:

```bash
python -m azure_lake.cli --input data/portfolio_sample.csv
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
make test             # 28 pruebas: 9 de reglas + 9 del lago y el
                      # pipeline + 3 de capas + 4 del CLI + 3 de consultas
```

Las pruebas verifican que la muestra se lea (24 créditos), que la
validación atrape PD fuera de rango, ids duplicados y estatus
desconocidos, que las cifras sean exactas (EAD $17,955,000,
pérdida esperada $358,595, morosidad 31.30%), que los segmentos
sumen al total y que el pipeline aborte con datos rotos en vez de
inventar números. También que cada zona cumpla su contrato: el
Bronce preserva lo crudo sin juzgarlo, la Plata no deja pasar filas
inválidas y el Oro reproduce las cifras conocidas. Y que las reglas
y el lago local funcionen con el SDK de Azure bloqueado.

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

- Es un pipeline por lotes sobre un CSV chico (24 créditos de
  ejemplo), no un pipeline en streaming ni un clúster.
- No hay modelo de PD ni de LGD: las probabilidades vienen dadas en
  el archivo. Calcularlas sería otro proyecto.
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
