"""
Capa: Reglas de negocio — validación, enriquecimiento y agregados de la
cartera, y el flujo Bronce → Plata → Oro sobre el lago.

Este módulo no sabe nada de Azure: no importa el SDK, no importa al
cliente del lago y no toca el disco. Trabaja con filas (listas de
dicts) y con un almacén que se le pasa por fuera — cualquier objeto
con ``write_text`` y ``read_text`` sirve, sea el lago real, el local
o el falso. Esa es la gracia: las reglas se prueban con un falso en
memoria y se publican contra Azure sin cambiar una línea.

La idea de fondo es la misma que en física estadística: una cartera
no se entiende crédito por crédito, sino por los promedios del
conjunto. Cada crédito trae su exposición (EAD, cuánto dinero hay en
juego), su probabilidad de impago (PD) y lo que se perdería si impaga
(LGD). La pérdida esperada de toda la cartera es el valor esperado
de esa distribución — la suma de EAD x PD x LGD — y la morosidad es
qué fracción de la exposición ya está vencida. Este módulo calcula
esos "momentos" de la cartera, los valida antes de creerse nada y
los deja guardados por zonas en el lago.

Las zonas, como un yacimiento estratificado — cada zona es un estado
de los datos y solo se llega a la siguiente pasando por la anterior:

- **Bronce**: los datos tal como llegan, sin tocar. El fósil: si una
  fila viene rota, aquí se guarda igual, para diagnosticar después.
- **Plata**: los datos limpios y validados. Aquí vive la compuerta:
  si la cartera no pasa la validación, el pipeline se detiene y no
  se escribe nada en Plata ni en Oro. Además se enriquece: pérdida
  esperada y buckets de PD.
- **Oro**: los agregados listos para el negocio — el resumen de la
  cartera y sus aperturas por segmento, estatus y bucket de PD.
"""

from __future__ import annotations

import csv
import io

__all__ = [
    "COLUMNS",
    "ESTATUS_VALIDOS",
    "PD_BUCKETS",
    "SILVER_COLUMNS",
    "read_portfolio",
    "rows_to_csv",
    "validate",
    "enrich",
    "portfolio_summary",
    "segment_summary",
    "status_summary",
    "pd_bucket_summary",
    "to_bronze",
    "to_silver",
    "to_gold",
    "run_pipeline",
]

# Las columnas que trae el CSV de entrada, en el orden en que vienen.
COLUMNS = ["id_credito", "segmento", "ead", "pd", "lgd", "estatus"]

# Lo que se escribe en Plata: las mismas más el enriquecimiento.
SILVER_COLUMNS = COLUMNS + ["perdida_esperada", "pd_bucket"]

# Tres estados, no dos, porque en una cartera real el impago y el
# atraso son cosas distintas: "vigente" es el préstamo que va al
# corriente; "vencido" es el que está atrasado o en periodo de gracia
# (la morosidad viva, que todavía puede curarse); "castigado" es el
# que ya se dio por perdido (Charged Off / Default en LendingClub).
# La morosidad del resumen solo cuenta lo vencido: lo castigado ya
# no es morosidad, es pérdida realizada, y vive en su propio renglón
# del Oro (ver resumen_estatus).
ESTATUS_VALIDOS = ("vigente", "vencido", "castigado")

# Los buckets de PD son los que un analista de riesgo miraría primero:
# casi nada de riesgo, riesgo medio y la cola donde se concentra el
# peligro. Los cortes (2%, 5%, 10%) son convención de trabajo, no ley.
PD_BUCKETS = ["<2%", "2-5%", "5-10%", ">=10%"]

# Rutas de las zonas dentro del contenedor del lago.
BRONZE_BLOB = "bronze/cartera_cruda.csv"
SILVER_BLOB = "silver/cartera_limpia.csv"
GOLD_BLOBS = {
    "resumen_cartera": "gold/resumen_cartera.csv",
    "resumen_segmento": "gold/resumen_segmento.csv",
    "resumen_estatus": "gold/resumen_estatus.csv",
    "resumen_buckets_pd": "gold/resumen_buckets_pd.csv",
}


def _numero(valor):
    """Convierte a float; si no se puede, devuelve None.

    Un dato que no es número no se inventa ni se tira: se marca como
    ausente y la validación lo reporta, igual que el esquema fijo de
    Spark dejaría un nulo. La decisión de si la cartera sirve se toma
    en un solo lugar (``validate``), no en la lectura.
    """
    if valor is None or valor == "":
        return None
    try:
        return float(valor)
    except (TypeError, ValueError):
        return None


def read_portfolio(fileobj):
    """Lee el CSV de la cartera y devuelve una lista de dicts.

    Las columnas numéricas (EAD, PD, LGD) se convierten a float; si
    un valor no es número queda como None para que la validación lo
    atrape. No se valida nada aquí: leer es leer, juzgar es otra capa.
    """
    rows = []
    for raw in csv.DictReader(fileobj):
        row = {col: (raw.get(col) or "").strip() for col in ("id_credito", "segmento", "estatus")}
        for col in ("ead", "pd", "lgd"):
            row[col] = _numero(raw.get(col))
        rows.append(row)
    return rows


def rows_to_csv(rows, fieldnames):
    """Serializa filas a texto CSV con encabezado."""
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=fieldnames)
    writer.writeheader()
    for row in rows:
        writer.writerow({k: row.get(k, "") for k in fieldnames})
    return buffer.getvalue()


def csv_to_rows(text):
    """La inversa de ``rows_to_csv`` para leer lo que se guardó."""
    return read_portfolio(io.StringIO(text))


def validate(rows):
    """Revisa que la cartera tenga sentido antes de calcular nada.

    Devuelve una lista de problemas (vacía = todo bien). Esto es lo
    primero que se hace en un ETL serio: si los datos de entrada están
    rotos, cualquier número que salga después es mentira con formato.
    Se revisan nulos, exposiciones y probabilidades fuera de rango,
    estatus desconocidos e ids duplicados.
    """
    issues = []
    if not rows:
        return ["la cartera está vacía (0 filas)"]
    for col in COLUMNS:
        n_null = sum(1 for r in rows if r.get(col) in (None, ""))
        if n_null:
            issues.append(f"columna {col}: {n_null} valores nulos")
    n_bad_ead = sum(1 for r in rows if r.get("ead") is not None and r["ead"] <= 0)
    if n_bad_ead:
        issues.append(f"ead: {n_bad_ead} filas con exposición <= 0")
    for col in ("pd", "lgd"):
        n_bad = sum(
            1 for r in rows
            if r.get(col) is not None and (r[col] < 0 or r[col] > 1)
        )
        if n_bad:
            issues.append(f"{col}: {n_bad} filas fuera del rango [0, 1]")
    for estatus in sorted({r["estatus"] for r in rows if r.get("estatus")}):
        if estatus not in ESTATUS_VALIDOS:
            issues.append(f"estatus desconocido: {estatus!r}")
    vistos = set()
    for r in rows:
        ident = r.get("id_credito")
        if ident and ident in vistos:
            issues.append(f"id_credito duplicado: {ident}")
        vistos.add(ident)
    return issues


def _pd_bucket(pd):
    """El bucket de PD al que pertenece un crédito."""
    if pd < 0.02:
        return "<2%"
    if pd < 0.05:
        return "2-5%"
    if pd < 0.10:
        return "5-10%"
    return ">=10%"


def enrich(rows):
    """Agrega pérdida esperada y bucket de PD a cada crédito.

    La pérdida esperada es el valor esperado de la pérdida de cada
    crédito: si impaga (probabilidad PD), se pierde la fracción LGD
    de lo expuesto (EAD). Como en física, el valor esperado es lo
    que se observaría en promedio si la cartera se "repitiera" muchas
    veces. Devuelve filas nuevas; las de entrada no se tocan.
    """
    out = []
    for row in rows:
        nuevo = dict(row)
        nuevo["perdida_esperada"] = row["ead"] * row["pd"] * row["lgd"]
        nuevo["pd_bucket"] = _pd_bucket(row["pd"])
        out.append(nuevo)
    return out


def _resumen(filas):
    """Las métricas de un grupo de créditos (toda la cartera o un trozo).

    La PD ponderada no es el promedio de las PD: es la suma de EAD x
    PD entre el EAD total, o sea, cada crédito pesa lo que pesa su
    exposición. Un crédito de 2.5 millones con PD 6% mueve la aguja
    mucho más que uno de 60 mil con PD 20%. Y la morosidad solo
    cuenta lo vencido (atrasado o en gracia): lo castigado ya no es
    morosidad, es pérdida, y se ve aparte en el resumen por estatus.
    """
    ead_total = sum(r["ead"] for r in filas)
    perdida = sum(r["perdida_esperada"] for r in filas)
    vencida = sum(r["ead"] for r in filas if r["estatus"] == "vencido")
    return {
        "numero_creditos": len(filas),
        "ead_total": ead_total,
        "perdida_esperada_total": perdida,
        "pd_ponderada": (
            sum(r["ead"] * r["pd"] for r in filas) / ead_total if ead_total else 0.0
        ),
        "cartera_vencida": vencida,
        "morosidad_pct": 100.0 * vencida / ead_total if ead_total else 0.0,
    }


def portfolio_summary(rows):
    """Una sola fila con las métricas de toda la cartera."""
    return _resumen(rows)


def _agrupar(rows, clave):
    """Agrupa filas por una clave, en orden alfabético de la clave."""
    grupos = {}
    for row in rows:
        grupos.setdefault(row[clave], []).append(row)
    out = []
    for valor in sorted(grupos):
        resumen = _resumen(grupos[valor])
        resumen[clave] = valor
        out.append(resumen)
    return out


def segment_summary(rows):
    """Las mismas métricas, abiertas por segmento.

    Aquí es donde se ve la concentración del riesgo: normalmente uno
    o dos segmentos se llevan casi toda la pérdida esperada aunque no
    sean los más grandes en exposición.
    """
    return _agrupar(rows, "segmento")


def status_summary(rows):
    """Exposición y pérdida esperada por estatus (vigente / vencido /
    castigado)."""
    return _agrupar(rows, "estatus")


def pd_bucket_summary(rows):
    """Exposición y pérdida esperada por bucket de PD.

    La lectura que importa: si la cola (>=10%) concentra mucha
    exposición, la cartera es frágil aunque el promedio se vea bien.
    """
    return _agrupar(rows, "pd_bucket")


_SUMMARY_FIELDS = [
    "numero_creditos",
    "ead_total",
    "perdida_esperada_total",
    "pd_ponderada",
    "cartera_vencida",
    "morosidad_pct",
]


def to_bronze(store, input_text):
    """Zona Bronce: los datos tal como llegan, sin tocar.

    Se guarda una copia exacta del CSV de entrada en
    ``bronze/cartera_cruda.csv``. No se valida nada aquí y no se
    enriquece nada: el Bronce es el fósil, y su trabajo es preservar
    lo que llegó — incluida una fila rota, si la hay — para que el
    problema se pueda diagnosticar después en vez de perderse en el
    camino. Devuelve (filas crudas, blob escrito).
    """
    store.write_text(BRONZE_BLOB, input_text)
    rows = read_portfolio(io.StringIO(input_text))
    return rows, BRONZE_BLOB


def to_silver(store, rows):
    """Zona Plata: los datos limpios y validados.

    Aquí vive la compuerta de calidad del pipeline: si la cartera no
    pasa la validación, se levanta ValueError y NO se escribe nada en
    Plata ni en Oro — mejor no tener salida que tener una salida que
    miente. Si pasa, se enriquece con la pérdida esperada y el bucket
    de PD y se guarda en ``silver/cartera_limpia.csv``. Devuelve
    (filas limpias y enriquecidas, blob escrito).
    """
    issues = validate(rows)
    if issues:
        raise ValueError("cartera inválida: " + "; ".join(issues))
    rows = enrich(rows)
    store.write_text(SILVER_BLOB, rows_to_csv(rows, SILVER_COLUMNS))
    return rows, SILVER_BLOB


def to_gold(store, rows):
    """Zona Oro: los agregados listos para el negocio.

    El resumen de toda la cartera y sus aperturas por segmento, por
    estatus y por bucket de PD — las cifras que un analista miraría
    cada mañana. Se guardan en ``gold/``. Devuelve (resúmenes, blobs
    escritos).
    """
    summaries = {
        "resumen_cartera": [portfolio_summary(rows)],
        "resumen_segmento": segment_summary(rows),
        "resumen_estatus": status_summary(rows),
        "resumen_buckets_pd": pd_bucket_summary(rows),
    }
    written = {}
    for name, summary_rows in summaries.items():
        if name == "resumen_cartera":
            fieldnames = _SUMMARY_FIELDS
        elif name == "resumen_segmento":
            fieldnames = ["segmento"] + _SUMMARY_FIELDS
        elif name == "resumen_estatus":
            fieldnames = ["estatus"] + _SUMMARY_FIELDS
        else:
            fieldnames = ["pd_bucket"] + _SUMMARY_FIELDS
        blob = GOLD_BLOBS[name]
        store.write_text(blob, rows_to_csv(summary_rows, fieldnames))
        written[name] = blob
    return summaries, written


def run_pipeline(store, input_text):
    """Corre el pipeline completo: Bronce -> Plata -> Oro.

    El orden importa y no es capricho: primero se preserva lo crudo
    (Bronce), luego se valida y se enriquece (Plata — si los datos
    están rotos se aborta con ValueError antes de calcular nada) y al
    final se agrega (Oro). Si algo falla a la mitad, no queda ninguna
    salida a medias haciéndose pasar por buena: la zona que falló
    simplemente no se escribe. Devuelve el resumen y los blobs
    escritos, agrupados por zona.
    """
    rows, bronze = to_bronze(store, input_text)
    rows, silver = to_silver(store, rows)
    summaries, gold = to_gold(store, rows)
    return {
        "summary": summaries["resumen_cartera"][0],
        "summaries": summaries,
        "blobs": {"bronze": bronze, "silver": silver, "gold": gold},
    }
