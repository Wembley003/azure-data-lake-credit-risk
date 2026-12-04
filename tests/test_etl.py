"""Pruebas de las reglas: validación, enriquecimiento y agregados.

Las cifras de referencia son las de la cartera real de LendingClub
(``data/lendingclub_sample.csv``, 50,000 préstamos): EAD total
$721,548,750 y pérdida esperada $92,217,618.26. Si este módulo da
otra cosa, el error está aquí, no en el lago — por eso las reglas
no saben nada de Azure.
"""

import csv
from pathlib import Path

import pytest

from azure_lake import etl

DATA = Path(__file__).resolve().parent.parent / "data" / "lendingclub_sample.csv"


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
    assert len(rows) == 50_000
    assert {r["segmento"] for r in rows} == {"A", "B", "C", "D", "E", "F", "G"}
    assert rows[0]["id_credito"] == "LC-000001"
    assert rows[0]["ead"] == pytest.approx(20_000.0)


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
    assert len(rows) == 50_000
    primero = rows[0]
    # LC-000001 (grado C): 20,000 x 0.219086 x 0.614755 = 2,693.68.
    assert primero["perdida_esperada"] == pytest.approx(2_693.68, abs=0.01)
    assert primero["pd_bucket"] == ">=10%"
    # Solo dos buckets tienen préstamos: el grado A cae en 5-10% y
    # todos los demás grados tienen PD observada >= 10%. Que no haya
    # nada en <2% ni en 2-5% es un hecho de la cartera, no un error:
    # hasta el mejor grado de LendingClub impaga el 6%.
    assert {r["pd_bucket"] for r in rows} == {"5-10%", ">=10%"}
    # Las filas de entrada no se tocan.
    assert "perdida_esperada" not in _rows()[0]


def test_resumen_reproduce_las_cifras_conocidas():
    rows = etl.enrich(_rows())
    resumen = etl.portfolio_summary(rows)
    assert resumen["numero_creditos"] == 50_000
    assert resumen["ead_total"] == pytest.approx(721_548_750.0)
    assert resumen["perdida_esperada_total"] == pytest.approx(92_217_618.26, abs=0.01)
    assert resumen["pd_ponderada"] == pytest.approx(0.2029, abs=1e-4)
    assert resumen["morosidad_pct"] == pytest.approx(2.31, abs=0.01)


def test_estatus_distinguen_vencido_de_castigado():
    # La morosidad viva (atrasado o en gracia) es chica; la pérdida
    # ya reconocida (castigado) es la que pesa. Si se mezclaran, la
    # morosidad saldría ~23% en vez de 2.31%.
    rows = etl.enrich(_rows())
    por_estatus = {r["estatus"]: r for r in etl.status_summary(rows)}
    assert por_estatus["castigado"]["numero_creditos"] == 9_703
    assert por_estatus["vencido"]["numero_creditos"] == 977
    assert por_estatus["vigente"]["numero_creditos"] == 39_320
    assert por_estatus["castigado"]["ead_total"] == pytest.approx(149_439_825.0)
    assert por_estatus["vencido"]["ead_total"] == pytest.approx(16_637_050.0)


def test_los_segmentos_suman_al_total():
    rows = etl.enrich(_rows())
    resumen = etl.portfolio_summary(rows)
    por_segmento = etl.segment_summary(rows)
    assert len(por_segmento) == 7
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
        assert sum(r["numero_creditos"] for r in agrupado) == 50_000
        assert sum(r["ead_total"] for r in agrupado) == pytest.approx(
            resumen["ead_total"]
        )


def test_la_pd_crece_con_el_grado():
    # El grado es un ordenamiento de riesgo: si la PD no creciera de
    # A a G, la calibración por grado estaría mal (o el grado no
    # significaría nada). Es la comprobación física de la muestra.
    rows = etl.enrich(_rows())
    pd_por_grado = [r["pd_ponderada"] for r in etl.segment_summary(rows)]
    assert pd_por_grado == sorted(pd_por_grado)
    assert pd_por_grado[0] == pytest.approx(0.0601, abs=1e-4)
    assert pd_por_grado[-1] == pytest.approx(0.4397, abs=1e-4)


def test_serializacion_csv_es_redonda():
    rows = etl.enrich(_rows())
    texto = etl.rows_to_csv(rows, etl.SILVER_COLUMNS)
    assert texto.splitlines()[0] == ",".join(etl.SILVER_COLUMNS)
    vueltas = etl.csv_to_rows(texto)
    assert len(vueltas) == 50_000
    assert vueltas[0]["ead"] == pytest.approx(20_000.0)
