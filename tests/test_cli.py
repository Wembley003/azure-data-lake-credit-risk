"""Pruebas de la línea de comandos: códigos de salida y resumen impreso.

Los códigos son parte del contrato, los mismos que en el ETL de
Spark: 0 = todo bien, 2 = argumentos mal, 3 = la cartera no pasó la
validación, 1 = cualquier otro error.
"""

from pathlib import Path

from azure_lake.cli import (
    EXIT_BAD_ARGS,
    EXIT_INVALID_DATA,
    EXIT_OK,
    main,
)

DATA = Path(__file__).resolve().parent.parent / "data" / "lendingclub_sample.csv"


def test_cli_ok_con_lago_local(tmp_path, capsys):
    root = tmp_path / "lake"
    codigo = main([
        "--input", str(DATA),
        "--backend", "local",
        "--local-root", str(root),
    ])
    assert codigo == EXIT_OK
    salida = capsys.readouterr().out
    assert "EAD total:            $721,548,750.00" in salida
    assert "Pérdida esperada:     $92,217,618.26" in salida
    assert (root / "bronze" / "cartera_cruda.csv").is_file()
    assert (root / "silver" / "cartera_limpia.csv").is_file()
    assert (root / "gold" / "resumen_cartera.csv").is_file()


def test_cli_entrada_inexistente_es_2(tmp_path):
    assert main(["--input", str(tmp_path / "no_existe.csv")]) == EXIT_BAD_ARGS


def test_cli_datos_rotos_es_3(tmp_path):
    malo = tmp_path / "malo.csv"
    malo.write_text(
        "id_credito,segmento,ead,pd,lgd,estatus\nX-001,PyME,100000,1.5,0.40,vigente\n",
        encoding="utf-8",
    )
    assert main([
        "--input", str(malo),
        "--backend", "local",
        "--local-root", str(tmp_path / "lake"),
    ]) == EXIT_INVALID_DATA
    # La compuerta funcionó: no quedó nada en Plata ni en Oro.
    assert not (tmp_path / "lake" / "silver").exists()
    assert not (tmp_path / "lake" / "gold").exists()


def test_cli_adls_sin_configuracion_es_2(tmp_path, monkeypatch):
    # Sin cadena de conexión ni cuenta+clave, el backend ADLS no se
    # puede construir: es un error de argumentos, no un 1.
    monkeypatch.delenv("AZURE_STORAGE_CONNECTION_STRING", raising=False)
    monkeypatch.delenv("AZURE_STORAGE_ACCOUNT", raising=False)
    monkeypatch.delenv("AZURE_STORAGE_KEY", raising=False)
    assert main([
        "--input", str(DATA),
        "--backend", "adls",
    ]) == EXIT_BAD_ARGS
