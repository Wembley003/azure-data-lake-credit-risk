"""
Capa: Cliente — un lago falso en memoria, para probar sin Azure.

El falso implementa el trozo del SDK de ``azure-storage-blob`` que
usa ``lake._AdlsStore`` y nada más: subir, bajar, listar y preguntar
si un blob existe. No hay red, no hay cuenta, no hay disco: los blobs
viven en un diccionario. Si el ETL funciona contra este falso, la
lógica está bien; contra Azure real solo cambia el transporte.

Se usa inyectándolo en el cliente:

    from azure_lake.fakes import FakeBlobServiceClient
    from azure_lake.lake import LakeClient
    lago = LakeClient(backend="adls", service_client=FakeBlobServiceClient())
"""

from __future__ import annotations

__all__ = ["FakeBlobServiceClient"]


class _FakeDownloader:
    """Lo que devuelve ``download_blob``: solo sabe ``readall()``."""

    def __init__(self, data):
        self._data = data

    def readall(self):
        return self._data


class _FakeBlob:
    """Un blob listado: al ETL solo le importa su nombre."""

    def __init__(self, name):
        self.name = name


class _FakeBlobClient:
    """El cliente de un solo blob (existe / sube / baja)."""

    def __init__(self, store, name):
        self._store = store
        self._name = name

    def exists(self):
        return self._name in self._store

    def upload_blob(self, data, overwrite=False):
        if not overwrite and self._name in self._store:
            raise ValueError(f"el blob {self._name!r} ya existe")
        if isinstance(data, str):
            data = data.encode("utf-8")
        self._store[self._name] = bytes(data)

    def download_blob(self):
        if self._name not in self._store:
            raise KeyError(f"blob no encontrado: {self._name!r}")
        return _FakeDownloader(self._store[self._name])


class _FakeContainerClient:
    """El cliente de un contenedor: un diccionario con métodos."""

    def __init__(self, store):
        self._store = store

    def upload_blob(self, name, data, overwrite=False):
        _FakeBlobClient(self._store, name).upload_blob(data, overwrite=overwrite)

    def download_blob(self, name):
        return _FakeBlobClient(self._store, name).download_blob()

    def get_blob_client(self, blob):
        return _FakeBlobClient(self._store, blob)

    def list_blobs(self, name_starts_with=None):
        for name in sorted(self._store):
            if name_starts_with is None or name.startswith(name_starts_with):
                yield _FakeBlob(name)


class FakeBlobServiceClient:
    """El cliente de servicio falso: contenedores bajo demanda.

    Cada contenedor es un diccionario independiente, como en Azure
    cada contenedor es un espacio de nombres independiente.
    """

    def __init__(self):
        self._containers = {}

    def get_container_client(self, container):
        if container not in self._containers:
            self._containers[container] = {}
        return _FakeContainerClient(self._containers[container])

    def create_container(self, container):
        return self.get_container_client(container)
