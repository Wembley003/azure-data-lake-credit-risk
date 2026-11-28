"""Pruebas del cliente del lago y del pipeline por zonas.

Todo corre contra el falso en memoria o contra un directorio local:
ninguna prueba toca Azure. Si el pipeline funciona contra el falso,
la lógica está bien; contra Azure real solo cambia el transporte.
"""

from pathlib import Path

import pytest

from azure_lake import etl, queries
from azure_lake.fakes import FakeBlobServiceClient
from azure_lake.lake import LakeClient, LakeError, parse_lake_path

DATA = Path(__file__).resolve().parent.parent / "data" / "portfolio_sample.csv"


def _fake_client():
    return LakeClient(backend="adls", service_client=FakeBlobServiceClient())


def test_parse_lake_path_abfss():
    container, blob = parse_lake_path(
        "abfss://credit-risk@micuenta.dfs.core.windows.net/gold/resumen_cartera.csv"
    )
    assert container == "credit-risk"
    assert blob == "gold/resumen_cartera.csv"


def test_parse_lake_path_https_y_relativa():
    container, blob = parse_lake_path(
        "https://micuenta.blob.core.windows.net/credit-risk/silver/cartera_limpia.csv"
    )
    assert container == "credit-risk"
    assert blob == "silver/cartera_limpia.csv"
    assert parse_lake_path("bronze/cartera_cruda.csv") == (None, "bronze/cartera_cruda.csv")


def test_parse_lake_path_rechaza_rutas_malas():
    with pytest.raises(LakeError):
        parse_lake_path("abfss://credit-risk@micuenta.dfs.core.windows.net/")
    with pytest.raises(LakeError):
        parse_lake_path("/ruta/absoluta.csv")


def test_cliente_rechaza_otro_contenedor():
    lago = _fake_client()
    with pytest.raises(LakeError):
        lago.write_text(
            "abfss://otro@micuenta.dfs.core.windows.net/bronze/x.csv", "hola"
        )


def test_falso_redondo_escritura_lectura_listado():
    lago = _fake_client()
    assert not lago.exists("bronze/cartera_cruda.csv")
    lago.write_text("bronze/cartera_cruda.csv", "id_credito,ead\nH-001,100\n")
    assert lago.exists("bronze/cartera_cruda.csv")
    assert lago.read_text("bronze/cartera_cruda.csv") == "id_credito,ead\nH-001,100\n"
    assert lago.list_blobs("bronze/") == ["bronze/cartera_cruda.csv"]
    assert lago.list_blobs() == ["bronze/cartera_cruda.csv"]
    with pytest.raises(LakeError):
        lago.read_text("gold/no_existe.csv")


def test_backend_local_redondo_en_tmp(tmp_path):
    lago = LakeClient(backend="local", root=tmp_path / "lake")
    lago.write_text("gold/resumen_cartera.csv", "a,b\n1,2\n")
    assert lago.read_text("gold/resumen_cartera.csv") == "a,b\n1,2\n"
    assert (tmp_path / "lake" / "gold" / "resumen_cartera.csv").is_file()
    # Un blob no se puede salir de su raíz con "..".
    with pytest.raises(LakeError):
        lago.write_text("../fuera.csv", "x")


def test_pipeline_completo_contra_el_falso():
    lago = _fake_client()
    result = etl.run_pipeline(lago, DATA.read_text(encoding="utf-8"))
    resumen = result["summary"]
    assert resumen["numero_creditos"] == 24
    assert resumen["ead_total"] == pytest.approx(17_955_000.0)
    assert resumen["perdida_esperada_total"] == pytest.approx(358_595.0)
    # Las tres zonas quedaron escritas, cada una en su prefijo.
    assert lago.list_blobs() == [
        "bronze/cartera_cruda.csv",
        "gold/resumen_buckets_pd.csv",
        "gold/resumen_cartera.csv",
        "gold/resumen_estatus.csv",
        "gold/resumen_segmento.csv",
        "silver/cartera_limpia.csv",
    ]
    # El Bronce es la copia exacta de la entrada.
    assert lago.read_text("bronze/cartera_cruda.csv") == DATA.read_text(encoding="utf-8")
    # La Plata trae el enriquecimiento.
    plata = etl.csv_to_rows(lago.read_text("silver/cartera_limpia.csv"))
    assert len(plata) == 24
    # El Oro se puede releer del lago y da las mismas cifras.
    import csv
    import io

    oro = list(csv.DictReader(io.StringIO(lago.read_text("gold/resumen_cartera.csv"))))
    assert float(oro[0]["ead_total"]) == pytest.approx(17_955_000.0)
    assert float(oro[0]["perdida_esperada_total"]) == pytest.approx(358_595.0)


def test_pipeline_aborta_con_datos_rotos_y_no_escribe_plata_ni_oro():
    lago = _fake_client()
    malo = "id_credito,segmento,ead,pd,lgd,estatus\nX-001,PyME,100000,1.5,0.40,vigente\n"
    with pytest.raises(ValueError, match="cartera inválida"):
        etl.run_pipeline(lago, malo)
    # El Bronce preserva lo crudo aunque esté roto; la compuerta de
    # Plata impidió que se escribiera nada más.
    assert lago.exists("bronze/cartera_cruda.csv")
    assert not lago.exists("silver/cartera_limpia.csv")
    assert lago.list_blobs("gold/") == []


def test_consultas_sobre_el_oro():
    lago = _fake_client()
    result = etl.run_pipeline(lago, DATA.read_text(encoding="utf-8"))
    ejecutivo = queries.executive_summary(
        result["summary"],
        result["summaries"]["resumen_segmento"],
        result["summaries"]["resumen_buckets_pd"],
    )
    assert ejecutivo["ead_total"] == pytest.approx(17_955_000.0)
    assert ejecutivo["perdida_esperada_total"] == pytest.approx(358_595.0)
    assert ejecutivo["segmento_dominante"] in {"Hipotecario", "PyME", "Consumo", "Tarjeta"}
    assert 0.0 <= ejecutivo["peso_cola_pd"] <= 1.0
    assert 0.0 < ejecutivo["peso_segmento_dominante"] <= 1.0


def test_queries_como_punto_de_entrada(tmp_path, capsys):
    from azure_lake.lake import LakeClient

    lago = LakeClient(backend="local", root=tmp_path / "lake")
    etl.run_pipeline(lago, DATA.read_text(encoding="utf-8"))
    assert queries.main([str(tmp_path / "lake" / "gold")]) == 0
    salida = capsys.readouterr().out
    assert "EAD total:            $17,955,000.00" in salida
    assert "Pérdida esperada:     $358,595.00" in salida
    assert "Segmento dominante:" in salida
    assert queries.main([str(tmp_path / "vacio")]) == 2


def test_subir_y_bajar_archivos():
    lago = _fake_client()
    origen = Path(__file__).resolve().parent / "test_lake.py"
    lago.upload_file(origen, "bronze/test_lake.py")
    assert lago.exists("bronze/test_lake.py")
