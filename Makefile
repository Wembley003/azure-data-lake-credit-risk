# Makefile — atajos para no tener que acordarse de los comandos largos.
#
#   make venv            crea el venv del proyecto e instala dependencias
#   make test            corre todas las pruebas (sin Azure)
#   make run             corre el pipeline contra el lago local (lake/)
#   make queries         resumen ejecutivo sobre el Oro local
#   make run-adls        corre el pipeline contra ADLS Gen2 real
#                        (necesita AZURE_STORAGE_CONNECTION_STRING
#                        o AZURE_STORAGE_ACCOUNT + AZURE_STORAGE_KEY)
#   make clean           borra el lago local, logs y cachés

VENV ?= .venv
PYTHON := $(VENV)/bin/python
# En esta VM /tmp es un tmpfs de 512 MB y pip desempaquetaba ahí los
# wheels grandes hasta llenarlo. Por eso el TMPDIR apunta a un
# directorio del disco grande.
export TMPDIR ?= $(CURDIR)/.pip-tmp

.PHONY: help venv install test run queries run-adls clean

help:
	@grep -E '^[a-z-]+:' $(MAKEFILE_LIST) | sed 's/:.*# / — /;s/^/  make /'

venv:
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install -q --upgrade pip
	$(VENV)/bin/pip install -q -r requirements.txt
	@echo "Venv listo en $(VENV). Actívalo con: source $(VENV)/bin/activate"

install: venv

test:
	$(PYTHON) -m pytest tests -q --basetemp=$(CURDIR)/.pytest-tmp

run:
	$(PYTHON) -m azure_lake.cli

queries:
	$(PYTHON) -m azure_lake.queries lake/gold

run-adls:
	$(PYTHON) -m azure_lake.cli --backend adls --show-queries

clean:
	rm -rf lake logs .pip-tmp .pytest_cache .pytest-tmp
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null || true
