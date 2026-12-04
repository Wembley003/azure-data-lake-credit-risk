"""Pruebas de la estructura por capas (Cliente / Reglas / Consultas).

El contrato, igual que en el ETL de Spark:

- Las reglas (``etl``) no saben nada del lago: no importan al
  cliente (``lake``, ``fakes``, ``cli``) ni al SDK de Azure. Por eso
  el pipeline se puede probar contra un falso en memoria y correr
  contra Azure sin cambiar una línea de reglas.
- El cliente no decide qué es una fila válida ni cuánto vale la
  pérdida esperada: no importa a las reglas.
- Las consultas (``queries``) leen el Oro ya calculado: no importan
  al cliente.

Si un módulo se agrega y no se ubica en una capa, la primera prueba
lo delata; si una capa importa lo que no debe, la segunda lo delata.
"""

import ast
import subprocess
import sys
import textwrap
from pathlib import Path

_PROJECT = Path(__file__).resolve().parent.parent
_PACKAGE = _PROJECT / "azure_lake"
DATA = _PROJECT / "data" / "lendingclub_sample.csv"

_CAPAS = {
    "cliente": {"cli", "lake", "fakes", "run_lake"},
    "reglas": {"etl"},
    "consultas": {"queries"},
}

# Módulos y librerías de salida/almacenamiento que las reglas no deben
# conocer: el almacenamiento vive en el cliente, no en las reglas.
_SALIDA = {"lake", "fakes"}
_LIBS_SALIDA = {"azure"}


def _modulos_importados(path: Path) -> set[str]:
    """Nombres de módulo que un archivo importa (resueltos a su raíz).

    ``from paquete.modulo import ...`` se resuelve a ``modulo`` y
    ``from azure.x import ...`` a ``azure``: lo que importa es qué
    parte del proyecto (o qué librería) se toca, no el submódulo.
    """
    tree = ast.parse(path.read_text(encoding="utf-8"))
    nombres = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                partes = alias.name.split(".")
                nombres.add(partes[1] if partes[0] == "azure_lake" and len(partes) > 1 else partes[0])
        elif isinstance(node, ast.ImportFrom):
            if node.module:
                partes = node.module.split(".")
                nombres.add(partes[1] if partes[0] == "azure_lake" and len(partes) > 1 else partes[0])
            else:
                for alias in node.names:
                    nombres.add(alias.name.split(".")[0])
    return nombres


def _capa_de(stem: str) -> str:
    for capa, modulos in _CAPAS.items():
        if stem in modulos:
            return capa
    raise AssertionError(f"módulo sin capa asignada: {stem}")


def test_todos_los_modulos_tienen_capa():
    vistos = set()
    for path in sorted(_PACKAGE.glob("*.py")):
        if path.stem == "__init__":
            continue
        vistos.add(path.stem)
        _capa_de(path.stem)
    assert vistos == set().union(*_CAPAS.values()) - {"run_lake"}
    assert (_PROJECT / "run_lake.py").exists()


def test_capas_no_se_mezclan():
    archivos = {p.stem: p for p in _PACKAGE.glob("*.py")}
    archivos["run_lake"] = _PROJECT / "run_lake.py"
    for stem, path in sorted(archivos.items()):
        if stem == "__init__":
            continue
        capa = _capa_de(stem)
        importados = _modulos_importados(path)
        if capa == "cliente":
            # El cliente cablea las reglas (el CLI corre el pipeline)
            # pero no decide preguntas de análisis ni toca la salida.
            assert not (importados & _CAPAS["consultas"]), (
                f"{stem} (cliente) importa de consultas: {importados & _CAPAS['consultas']}"
            )
        elif capa == "reglas":
            assert not (importados & _SALIDA), (
                f"{stem} (reglas) importa módulos de salida: {importados & _SALIDA}"
            )
            assert not (importados & _CAPAS["cliente"]), (
                f"{stem} (reglas) importa del cliente: {importados & _CAPAS['cliente']}"
            )
            assert not (importados & _LIBS_SALIDA), (
                f"{stem} (reglas) importa librerías de salida: {importados & _LIBS_SALIDA}"
            )
        elif capa == "consultas":
            assert not (importados & _CAPAS["cliente"]), (
                f"{stem} (consultas) importa del cliente: {importados & _CAPAS['cliente']}"
            )
            assert not (importados & _CAPAS["reglas"]), (
                f"{stem} (consultas) importa de reglas: {importados & _CAPAS['reglas']}"
            )


def test_reglas_y_lago_local_funcionan_sin_el_sdk_de_azure(tmp_path):
    # La prueba fuerte: con ``azure`` bloqueado, las reglas dan las
    # cifras conocidas y el lago local sigue funcionando. Si algo
    # dependiera del SDK, esto se cae.
    codigo = textwrap.dedent(
        """
        import importlib.abc
        import sys
        from pathlib import Path
        sys.path.insert(0, r"%s")

        class _Bloqueo(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                if fullname.split(".")[0] == "azure":
                    raise ImportError("bloqueado en esta prueba: " + fullname)
                return None

        sys.meta_path.insert(0, _Bloqueo())
        from azure_lake import etl
        from azure_lake.lake import LakeClient

        texto = Path(r"%s").read_text(encoding="utf-8")
        lago = LakeClient(backend="local", root=r"%s")
        resultado = etl.run_pipeline(lago, texto)
        resumen = resultado["summary"]
        assert resumen["numero_creditos"] == 50_000
        assert resumen["ead_total"] == 721_548_750
        assert round(resumen["perdida_esperada_total"], 2) == 92_217_618.26
        assert round(resumen["pd_ponderada"], 4) == 0.2029
        assert round(resumen["morosidad_pct"], 2) == 2.31
        assert lago.exists("gold/resumen_cartera.csv")
        print("reglas y lago local OK sin azure")
        """
        % (str(_PROJECT), str(DATA), str(tmp_path / "lake"))
    )
    resultado = subprocess.run(
        [sys.executable, "-c", codigo],
        capture_output=True,
        text=True,
        cwd=str(_PROJECT),
    )
    assert resultado.returncode == 0, resultado.stderr
    assert "reglas y lago local OK sin azure" in resultado.stdout
