"""Punto de entrada del lago: corre el CLI.

    python run_lake.py --input data/lendingclub_sample.csv
"""

from azure_lake.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
