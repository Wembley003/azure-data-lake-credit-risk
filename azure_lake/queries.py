"""
Capa: Consultas o análisis — preguntas sobre el Oro ya calculado.

Este módulo no lee del lago ni calcula métricas nuevas: recibe las
filas de los resúmenes de Oro (las mismas que guarda ``etl.to_gold``)
y responde las preguntas que un analista haría encima de ellas.
Por eso no importa al cliente ni al SDK: si las cifras de Oro están
bien, las respuestas están bien, venga el Oro de Azure, del disco o
de un falso en memoria.

La pregunta que importa en riesgo de crédito no es cuánto se pierde
en promedio, sino dónde se concentra la pérdida: un promedio bajo
con una cola gorda es una cartera frágil, no una cartera sana.

Como punto de entrada independiente (igual que la exportación a Excel
del ETL de Spark), este módulo también se corre solo:

    python -m azure_lake.queries lake/gold

Lee los tres resúmenes de Oro de un directorio local e imprime el
resumen ejecutivo. No habla con el lago: lee archivos, como leería
un analista los CSV que bajó del lago.
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

__all__ = ["tail_share", "top_segment", "executive_summary", "main"]


def tail_share(bucket_rows):
    """Qué fracción de la pérdida esperada vive en la cola (>=10% de PD).

    Devuelve un número entre 0 y 1. Si la cola se lleva más de la
    mitad de la pérdida esperada, la cartera depende de pocos créditos
    malos: eso es concentración, no diversificación.
    """
    total = sum(float(r["perdida_esperada_total"]) for r in bucket_rows)
    if total == 0:
        return 0.0
    cola = sum(
        float(r["perdida_esperada_total"])
        for r in bucket_rows
        if r["pd_bucket"] == ">=10%"
    )
    return cola / total


def top_segment(segment_rows):
    """El segmento que más pérdida esperada concentra y su peso.

    Devuelve (segmento, fracción de la pérdida esperada total). Es el
    primer renglón que un analista miraría para decidir dónde poner
    la lupa.
    """
    total = sum(float(r["perdida_esperada_total"]) for r in segment_rows)
    if total == 0:
        return None, 0.0
    top = max(segment_rows, key=lambda r: float(r["perdida_esperada_total"]))
    return top["segmento"], float(top["perdida_esperada_total"]) / total


def executive_summary(summary_row, segment_rows, bucket_rows):
    """El resumen ejecutivo en un dict: las cifras que importan.

    No es un cálculo nuevo, es la selección: EAD, pérdida esperada,
    morosidad, el segmento dominante y el peso de la cola. Lo que
    cabe en el primer párrafo de un reporte matutino.
    """
    segmento, peso = top_segment(segment_rows)
    return {
        "numero_creditos": int(summary_row["numero_creditos"]),
        "ead_total": float(summary_row["ead_total"]),
        "perdida_esperada_total": float(summary_row["perdida_esperada_total"]),
        "pd_ponderada": float(summary_row["pd_ponderada"]),
        "morosidad_pct": float(summary_row["morosidad_pct"]),
        "segmento_dominante": segmento,
        "peso_segmento_dominante": peso,
        "peso_cola_pd": tail_share(bucket_rows),
    }


def _leer_csv(ruta):
    """Lee un CSV de Oro y devuelve sus filas como dicts de texto."""
    with open(ruta, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def main(argv=None):
    """Punto de entrada: resumen ejecutivo desde un directorio de Oro.

    Uso: ``python -m azure_lake.queries lake/gold``. Devuelve 0 si
    los tres resúmenes se leyeron, 2 si falta alguno.
    """
    parser = argparse.ArgumentParser(
        description="Resumen ejecutivo sobre los CSV de Oro del lago."
    )
    parser.add_argument(
        "gold_dir", nargs="?",
        default=str(Path(__file__).resolve().parent.parent / "lake" / "gold"),
        help="directorio con los CSV de Oro (por defecto: lake/gold)",
    )
    args = parser.parse_args(argv)
    gold = Path(args.gold_dir)
    faltantes = [
        nombre for nombre in (
            "resumen_cartera.csv",
            "resumen_segmento.csv",
            "resumen_buckets_pd.csv",
        )
        if not (gold / nombre).is_file()
    ]
    if faltantes:
        print(f"Faltan resúmenes de Oro en {gold}: {', '.join(faltantes)}")
        return 2
    resumen = _leer_csv(gold / "resumen_cartera.csv")[0]
    ejecutivo = executive_summary(
        resumen,
        _leer_csv(gold / "resumen_segmento.csv"),
        _leer_csv(gold / "resumen_buckets_pd.csv"),
    )
    print(f"Créditos:              {ejecutivo['numero_creditos']}")
    print(f"EAD total:            ${ejecutivo['ead_total']:,.2f}")
    print(f"Pérdida esperada:     ${ejecutivo['perdida_esperada_total']:,.2f}")
    print(f"PD ponderada:         {ejecutivo['pd_ponderada']:.4f}")
    print(f"Morosidad:            {ejecutivo['morosidad_pct']:.2f}%")
    print(f"Segmento dominante:   {ejecutivo['segmento_dominante']} "
          f"({ejecutivo['peso_segmento_dominante']:.1%} de la pérdida esperada)")
    print(f"Peso de la cola (>=10% PD): {ejecutivo['peso_cola_pd']:.1%}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
