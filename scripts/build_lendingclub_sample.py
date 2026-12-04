"""Genera ``data/lendingclub_sample.csv`` desde el parquet de LendingClub.

Uso (desde la raíz del proyecto):

    python scripts/build_lendingclub_sample.py \
        --parquet ~/workspace/real-data/fannie-mae/lendingclub-zyplai-train.parquet

La fuente es el split ``train`` del dataset de Hugging Face
``zyplai/stabilization-uplift`` (archivo ``lending_club/train.parquet``),
un subconjunto documentado de los préstamos reales de LendingClub
2007–2018. Descargado el 4 dic 2026; SHA-256
``5780cb1819e822325946db81ad2280e6bbab92c1c0412e9ac4d5f234d4eb69ab``;
50,000 préstamos × 112 columnas; 7,116,352 bytes.

Criterio de la muestra: **los 50,000 préstamos del split, sin muestreo
adicional y sin semilla** — no hay azar que reproducir, el archivo
entero es la cartera. El parquet no trae identificador de préstamo,
así que se asigna ``LC-000001`` … ``LC-050000`` en el orden del
archivo (determinista).

El pipeline no trae PD ni LGD por préstamo: en LendingClub lo que se
observa es el desenlace (``loan_status``), no una probabilidad. Por
eso la PD y la LGD se calibran por grado (A–G) sobre los 50,000
préstamos, como se calibraría una tabla de mortalidad: cada préstamo
hereda la tasa observada de su grado. Es la misma idea que en física:
cuando no se puede medir una partícula, se mide el comportamiento del
conjunto al que pertenece y se le asigna el promedio del conjunto.

- ``segmento`` = ``grade`` (A–G). El grado es lo que LendingClub ya
  usaba para ordenar el riesgo: A paga poco interés porque impaga
  poco; G paga mucho porque impaga mucho. Las tasas lo confirman
  (PD observada: A 6.01%, B 12.82%, C 21.91%, D 29.48%, E 37.23%,
  F 42.88%, G 43.97%).
- ``ead`` = ``funded_amnt`` (lo financiado, en dólares). Todos los
  préstamos tienen ``funded_amnt > 0`` y sin nulos.
- ``pd`` = tasa de impago observada del grado: préstamos con
  ``loan_status`` en {Charged Off, Default} entre todos los del
  grado (incluye los 21 "Does not meet the credit policy,
  Status:Charged Off").
- ``lgd`` = pérdida de principal realizada del grado: entre los
  préstamos castigados del grado, (funded_amnt − total_rec_prncp −
  recoveries) / funded_amnt. O sea, de cada dólar prestado a un
  préstamo que terminó castigado, qué fracción no se recuperó ni con
  pagos ni con cobranza. La LGD también crece con el grado
  (A 51.22% … G 72.86%), como debe ser: el que impaga en el grado
  malo, además, devuelve menos.
- ``estatus`` = vigente / vencido / castigado, desde ``loan_status``:
  vigente = Fully Paid (y "…Status:Fully Paid"); vencido = Late
  (16-30 días), Late (31-120 días) o In Grace Period — la morosidad
  viva, la que todavía puede curarse; castigado = Charged Off o
  Default — la pérdida ya reconocida.

Comprobación que el script imprime al final: la pérdida esperada del
modelo (suma de EAD × PD × LGD) contra la pérdida de principal
realizada (suma de funded_amnt − total_rec_prncp − recoveries sobre
los castigados). Si el modelo está bien calibrado, ambas tienen que
estar cerca: con estos datos la esperada es el 97.9% de la realizada.
Si divergieran mucho, la calibración estaría mal, no el pipeline.

Este script necesita pandas y pyarrow; el pipeline en sí sigue en
stdlib (sin pandas ni Spark), como antes.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PARQUET = (
    Path.home()
    / "workspace"
    / "real-data"
    / "fannie-mae"
    / "lendingclub-zyplai-train.parquet"
)
DEFAULT_OUTPUT = PROJECT_ROOT / "data" / "lendingclub_sample.csv"

# El desenlace observado, no una probabilidad: el impago es Charged
# Off o Default. Los 21 "Does not meet the credit policy,
# Status:Charged Off" también impagaron, aunque no cumplieran la
# política de crédito al originarse.
DEFAULT_STATUS = ("Charged Off", "Default")
# La morosidad viva: atrasado o en periodo de gracia. Todavía puede
# curarse, así que no es pérdida reconocida: es "vencido", no
# "castigado". La distinción importa porque la morosidad que reporta
# el pipeline es solo esta.
LATE_STATUS = ("Late (16-30 days)", "Late (31-120 days)", "In Grace Period")


def _estatus(loan_status: str) -> str:
    """El estatus del pipeline desde el loan_status de LendingClub."""
    if loan_status in DEFAULT_STATUS or loan_status.endswith("Status:Charged Off"):
        return "castigado"
    if loan_status in LATE_STATUS:
        return "vencido"
    if loan_status == "Fully Paid" or loan_status.endswith("Status:Fully Paid"):
        return "vigente"
    raise ValueError(f"loan_status sin mapeo: {loan_status!r}")


def build(parquet_path: Path, output_path: Path) -> dict:
    """Lee el parquet, calibra PD/LGD por grado y escribe el CSV."""
    sha = hashlib.sha256(parquet_path.read_bytes()).hexdigest()
    df = pd.read_parquet(parquet_path)
    if df["funded_amnt"].isna().any() or (df["funded_amnt"] <= 0).any():
        raise ValueError("funded_amnt con nulos o no positivo: no hay EAD")
    if df["grade"].isna().any() or df["loan_status"].isna().any():
        raise ValueError("grade o loan_status con nulos: no se puede mapear")

    es_default = df["loan_status"].isin(DEFAULT_STATUS) | df["loan_status"].str.endswith(
        "Status:Charged Off"
    )
    df["es_default"] = es_default
    # Pérdida de principal realizada por préstamo castigado: lo
    # prestado menos lo recuperado en pagos (total_rec_prncp) menos
    # lo recuperado en cobranza (recoveries). Lo que no volvió.
    df["perdida_realizada"] = 0.0
    df.loc[es_default, "perdida_realizada"] = (
        df.loc[es_default, "funded_amnt"]
        - df.loc[es_default, "total_rec_prncp"]
        - df.loc[es_default, "recoveries"]
    )

    # Calibración por grado sobre los 50,000 préstamos.
    pd_por_grado = df.groupby("grade")["es_default"].mean()
    lgd_por_grado = df[es_default].groupby("grade").apply(
        lambda g: g["perdida_realizada"].sum() / g["funded_amnt"].sum(),
        include_groups=False,
    )

    df["pd"] = df["grade"].map(pd_por_grado).round(6)
    df["lgd"] = df["grade"].map(lgd_por_grado).round(6)
    df["estatus"] = df["loan_status"].map(_estatus)
    df["id_credito"] = [f"LC-{i + 1:06d}" for i in range(len(df))]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["id_credito", "segmento", "ead", "pd", "lgd", "estatus"])
        for _, r in df.iterrows():
            writer.writerow(
                [r["id_credito"], r["grade"], int(r["funded_amnt"]),
                 f"{r['pd']:.6f}", f"{r['lgd']:.6f}", r["estatus"]]
            )

    # Cifras de verificación (las mismas que el pipeline calculará).
    ead_total = float(df["funded_amnt"].sum())
    perdida_esperada = float((df["funded_amnt"] * df["pd"] * df["lgd"]).sum())
    perdida_realizada = float(df["perdida_realizada"].sum())
    ead_vencida = float(df.loc[df["estatus"] == "vencido", "funded_amnt"].sum())
    ead_castigada = float(df.loc[df["estatus"] == "castigado", "funded_amnt"].sum())
    return {
        "sha256": sha,
        "filas": len(df),
        "ead_total": ead_total,
        "perdida_esperada": perdida_esperada,
        "perdida_realizada": perdida_realizada,
        "pd_observada_conteo": float(es_default.mean()),
        "pd_ponderada_ead": float(
            (df["funded_amnt"] * df["pd"]).sum() / ead_total
        ),
        "morosidad_pct": 100.0 * ead_vencida / ead_total,
        "castigada_pct_ead": 100.0 * ead_castigada / ead_total,
        "pd_por_grado": {g: round(v, 6) for g, v in pd_por_grado.items()},
        "lgd_por_grado": {g: round(v, 6) for g, v in lgd_por_grado.items()},
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Genera data/lendingclub_sample.csv desde el parquet "
        "de LendingClub (Hugging Face zyplai/stabilization-uplift)."
    )
    parser.add_argument("--parquet", default=str(DEFAULT_PARQUET))
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT))
    args = parser.parse_args(argv)
    resumen = build(Path(args.parquet), Path(args.output))
    print(f"Parquet SHA-256: {resumen['sha256']}")
    print(f"Filas escritas:  {resumen['filas']}")
    print(f"EAD total:       ${resumen['ead_total']:,.2f}")
    print(f"Pérdida esperada (EAD x PD x LGD): ${resumen['perdida_esperada']:,.2f}")
    print(f"Pérdida realizada (principal):      ${resumen['perdida_realizada']:,.2f}")
    print(f"PD observada (conteo): {resumen['pd_observada_conteo']:.4%}")
    print(f"PD ponderada por EAD:  {resumen['pd_ponderada_ead']:.4%}")
    print(f"Morosidad (EAD vencida): {resumen['morosidad_pct']:.2f}%")
    print(f"Castigada (EAD):         {resumen['castigada_pct_ead']:.2f}%")
    print(f"PD por grado:  {resumen['pd_por_grado']}")
    print(f"LGD por grado: {resumen['lgd_por_grado']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
