"""Pruebas de las reglas: validación, enriquecimiento y agregados.

Las cifras de referencia son las mismas de los proyectos hermanos
(la cartera es la misma de ``credit-risk-agent-adk`` y del ETL de
Spark): EAD total $17,955,000 y pérdida esperada $358,595. Si este
módulo da otra cosa, el error está aquí, no en el lago — por eso las
reglas no saben nada de Azure.
"""

import csv
from pathlib import Path

import pytest

from azure_lake import etl

DATA = Path(__file__).resolve().parent.parent / "data" / "portfolio_sample.csv"


def _rows():
    with open(DATA, newline="", encoding="utf-8") as f:
        return etl.read_portfolio(f)


def _csv_malo(tmp_path, fila="X-001,PyME,100000,1.5,0.40,vigente\n"):
    malo = tmp_path / "malo.csv"
    malo.write_text(
        "id_credito,segmento,ead,pd,lgd,estatus\n" + fila,
        encoding="utf-8",
    )
    return malo


def test_lee_la_muestra_completa():
    rows = _rows()
    assert len(rows) == 24
    assert {r["segmento"] for r in rows} == {"Hipotecario", "PyME", "Consumo", "Tarjeta"}
    assert rows[0]["id_credito"] == "H-001"
    assert rows[0]["ead"] == pytest.approx(1_200_000.0)


def test_la_muestra_pasa_la_validacion():
    assert etl.validate(_rows()) == []


def test_validacion_atrapa_pd_fuera_de_rango(tmp_path):
    with open(_csv_malo(tmp_path), newline="", encoding="utf-8") as f:
        rows = etl.read_portfolio(f)
    issues = etl.validate(rows)
    assert any("pd" in i and "[0, 1]" in i for i in issues)


def test_validacion_atrapa_duplicados_y_estatus(tmp_path):
    malo = tmp_path / "malo.csv"
    malo.write_text(
        "id_credito,segmento,ead,pd,lgd,estatus\n"
        "X-001,PyME,100000,0.05,0.40,vigente\n"
        "X-001,PyME,100000,0.05,0.40,raro\n",
        encoding="utf-8",
    )
    with open(malo, newline="", encoding="utf-8") as f:
        rows = etl.read_portfolio(f)
    issues = etl.validate(rows)
    assert any("duplicado: X-001" in i for i in issues)
    assert any("estatus desconocido" in i for i in issues)


def test_validacion_atrapa_cartera_vacia_y_ead_no_positivo():
    assert etl.validate([]) == ["la cartera está vacía (0 filas)"]
    rows = [
        {"id_credito": "X-1", "segmento": "PyME", "ead": 0.0,
         "pd": 0.05, "lgd": 0.4, "estatus": "vigente"},
        {"id_credito": "X-2", "segmento": "PyME", "ead": -5.0,
         "pd": 0.05, "lgd": 0.4, "estatus": "vigente"},
    ]
    issues = etl.validate(rows)
    assert any("exposición <= 0" in i for i in issues)


def test_enriquecimiento_agrega_perdida_y_bucket():
    rows = etl.enrich(_rows())
    assert len(rows) == 24
    primero = rows[0]
    # H-001: 1,200,000 x 0.01 x 0.25 = 3,000.
    assert primero["perdida_esperada"] == pytest.approx(3_000.0)
    assert primero["pd_bucket"] == "<2%"
    assert set(etl.PD_BUCKETS) == {r["pd_bucket"] for r in rows}
    # Las filas de entrada no se tocan.
    assert "perdida_esperada" not in _rows()[0]


def test_resumen_reproduce_las_cifras_conocidas():
    rows = etl.enrich(_rows())
    resumen = etl.portfolio_summary(rows)
    assert resumen["numero_creditos"] == 24
    assert resumen["ead_total"] == pytest.approx(17_955_000.0)
    assert resumen["perdida_esperada_total"] == pytest.approx(358_595.0)
    assert resumen["pd_ponderada"] == pytest.approx(0.0430, abs=1e-4)
    assert resumen["morosidad_pct"] == pytest.approx(31.30, abs=0.01)


def test_los_segmentos_suman_al_total():
    rows = etl.enrich(_rows())
    resumen = etl.portfolio_summary(rows)
    por_segmento = etl.segment_summary(rows)
    assert len(por_segmento) == 4
    assert sum(r["ead_total"] for r in por_segmento) == pytest.approx(
        resumen["ead_total"]
    )
    assert sum(r["perdida_esperada_total"] for r in por_segmento) == pytest.approx(
        resumen["perdida_esperada_total"]
    )
    assert [r["segmento"] for r in por_segmento] == sorted(
        r["segmento"] for r in por_segmento
    )


def test_buckets_y_estatus_cubren_toda_la_cartera():
    rows = etl.enrich(_rows())
    resumen = etl.portfolio_summary(rows)
    for agrupado in (etl.pd_bucket_summary(rows), etl.status_summary(rows)):
        assert sum(r["numero_creditos"] for r in agrupado) == 24
        assert sum(r["ead_total"] for r in agrupado) == pytest.approx(
            resumen["ead_total"]
        )


def test_serializacion_csv_es_redonda():
    rows = etl.enrich(_rows())
    texto = etl.rows_to_csv(rows, etl.SILVER_COLUMNS)
    assert texto.splitlines()[0] == ",".join(etl.SILVER_COLUMNS)
    vueltas = etl.csv_to_rows(texto)
    assert len(vueltas) == 24
    assert vueltas[0]["ead"] == pytest.approx(1_200_000.0)
