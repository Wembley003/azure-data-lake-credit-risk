"""
Capa: Cliente (presentación) — la línea de comandos del lago.

    python -m azure_lake.cli --input data/lendingclub_sample.csv

corre el pipeline Bronce -> Plata -> Oro contra el lago local
(``lake/``) sin tocar Azure. Para el lago real:

    AZURE_LAKE_BACKEND=adls \\
    AZURE_STORAGE_CONNECTION_STRING='...' \\
    python -m azure_lake.cli --input data/lendingclub_sample.csv

Los códigos de salida son parte del contrato, los mismos que en el
ETL de Spark: 0 = todo bien, 2 = argumentos mal, 3 = la cartera no
pasó la validación, 1 = cualquier otro error.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import etl
from .lake import LakeClient, LakeError

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_BAD_ARGS = 2
EXIT_INVALID_DATA = 3

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT = PROJECT_ROOT / "data" / "lendingclub_sample.csv"


def _parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Lago de datos de riesgo de crédito sobre ADLS Gen2 "
        "(o un lago local, sin Azure)."
    )
    parser.add_argument(
        "--input", default=str(DEFAULT_INPUT),
        help="CSV de la cartera (por defecto: data/lendingclub_sample.csv)",
    )
    parser.add_argument(
        "--backend", default=None, choices=["local", "adls"],
        help="backend del lago (por defecto: AZURE_LAKE_BACKEND o 'local')",
    )
    parser.add_argument(
        "--container", default=None,
        help="contenedor del lago (por defecto: AZURE_STORAGE_CONTAINER "
        "o 'credit-risk')",
    )
    parser.add_argument(
        "--account", default=None,
        help="cuenta de almacenamiento de Azure (solo backend adls)",
    )
    parser.add_argument(
        "--local-root", default=None,
        help="directorio del lago local (por defecto: AZURE_LAKE_LOCAL_ROOT "
        "o 'lake/')",
    )
    return parser.parse_args(argv)


def _print_summary(summary):
    print(f"Créditos:              {summary['numero_creditos']}")
    print(f"EAD total:            ${summary['ead_total']:,.2f}")
    print(f"Pérdida esperada:     ${summary['perdida_esperada_total']:,.2f}")
    print(f"PD ponderada:         {summary['pd_ponderada']:.4f}")
    print(f"Cartera vencida:      ${summary['cartera_vencida']:,.2f}")
    print(f"Morosidad:            {summary['morosidad_pct']:.2f}%")


def main(argv=None):
    args = _parse_args(argv)
    input_path = Path(args.input)
    if not input_path.exists():
        print(f"No existe el archivo de entrada: {input_path}", file=sys.stderr)
        return EXIT_BAD_ARGS
    try:
        client = LakeClient.from_env(
            backend=args.backend,
            container=args.container,
            account=args.account,
            root=args.local_root,
        )
    except LakeError as exc:
        print(f"Error de configuración del lago: {exc}", file=sys.stderr)
        return EXIT_BAD_ARGS
    try:
        input_text = input_path.read_text(encoding="utf-8")
        result = etl.run_pipeline(client, input_text)
    except ValueError as exc:
        # La validación falló: los datos están rotos y el pipeline se
        # niega a inventar números con ellos. Eso es un 3, no un 1.
        print(f"Error: {exc}", file=sys.stderr)
        return EXIT_INVALID_DATA
    except LakeError as exc:
        print(f"Error del lago: {exc}", file=sys.stderr)
        return EXIT_ERROR
    except Exception as exc:  # noqa: BLE001 - el CLI reporta y sale con 1
        print(f"Error inesperado: {exc}", file=sys.stderr)
        return EXIT_ERROR
    _print_summary(result["summary"])
    blobs = result["blobs"]
    print(f"Bronce en: {blobs['bronze']}")
    print(f"Plata en:  {blobs['silver']}")
    for name, blob in blobs["gold"].items():
        print(f"Oro {name}: {blob}")
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
