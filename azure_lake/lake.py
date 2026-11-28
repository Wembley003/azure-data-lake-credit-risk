"""
Capa: Cliente — el cliente del lago (ADLS Gen2 o un directorio local).

Un data lake, en el fondo, es un sistema de archivos con pretensiones:
directorios que se llaman zonas y archivos que se llaman blobs. La
diferencia con un disco cualquiera es que el lago vive en la nube,
que muchos procesos pueden leer y escribir a la vez, y que las rutas
tienen un esquema propio (``abfss://``). Este módulo es el que sabe
hablar ese esquema y el que esconde si debajo hay Azure de verdad o
un directorio local: el resto del proyecto solo ve ``write_text``,
``read_text``, ``exists`` y ``list_blobs``.

Dos backends, y la elección es explícita:

- ``local``: el lago es un directorio del disco (por defecto
  ``lake/``). Es como se desarrolla y se prueba todo sin pagar nada.
- ``adls``: el lago es un contenedor de Azure Data Lake Storage Gen2
  (que es Blob Storage con el sistema de archivos jerárquico
  activado). Necesita o bien una cadena de conexión
  (``AZURE_STORAGE_CONNECTION_STRING``) o bien cuenta + clave
  (``AZURE_STORAGE_ACCOUNT`` + ``AZURE_STORAGE_KEY``). El SDK de
  Azure solo se importa cuando se pide este backend: el resto del
  proyecto corre sin él.
"""

from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import urlparse

__all__ = [
    "LakeClient",
    "LakeError",
    "parse_lake_path",
    "DEFAULT_CONTAINER",
]

DEFAULT_CONTAINER = "credit-risk"


class LakeError(Exception):
    """Algo salió mal hablando con el lago (configuración, red, permisos)."""


def parse_lake_path(path):
    """Desarma una ruta del lago en (contenedor, blob).

    Acepta tres formas, porque cada una aparece en un contexto
    distinto:

    - ``abfss://<contenedor>@<cuenta>.dfs.core.windows.net/<blob>``
      (la forma canónica de ADLS Gen2, la que se usa en Spark y en
      la documentación de Azure).
    - ``https://<cuenta>.blob.core.windows.net/<contenedor>/<blob>``
      (la URL HTTPS del blob, la que se copia del portal).
    - ``<blob>`` a secas, como ``gold/resumen_cartera.csv``: el
      contenedor es el del cliente y la ruta es relativa al lago.

    Devuelve ``(contenedor_o_None, blob)``: el contenedor es None
    cuando la ruta no lo trae (el caso relativo).
    """
    path = str(path)
    if path.startswith("abfss://"):
        parsed = urlparse(path)
        netloc = parsed.netloc
        if "@" in netloc:
            container, _account = netloc.split("@", 1)
        else:
            container, _account = netloc, None
        blob = parsed.path.lstrip("/")
        if not container or not blob:
            raise LakeError(f"ruta abfss incompleta: {path!r}")
        return container, blob
    if path.startswith("https://"):
        parsed = urlparse(path)
        parts = [p for p in parsed.path.split("/") if p]
        if len(parts) < 2:
            raise LakeError(f"URL de blob incompleta: {path!r}")
        return parts[0], "/".join(parts[1:])
    if not path or path.startswith("/"):
        raise LakeError(f"ruta de blob no válida: {path!r}")
    return None, path


class _LocalStore:
    """El lago como directorio local: cada blob es un archivo.

    Es el backend de desarrollo. No tiene red, no cobra, no falla por
    permisos: si el ETL funciona contra este almacén, la lógica está
    bien y lo único que falta para Azure es la conexión.
    """

    def __init__(self, root):
        self.root = Path(root)

    def _path(self, blob):
        # Un blob nunca debe salirse de su raíz: si la ruta trae
        # ".." se rechaza en vez de escribir fuera del lago.
        target = (self.root / blob).resolve()
        if target != self.root.resolve() and self.root.resolve() not in target.parents:
            raise LakeError(f"ruta de blob fuera del lago: {blob!r}")
        return target

    def write_text(self, blob, text):
        target = self._path(blob)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def read_text(self, blob):
        target = self._path(blob)
        if not target.is_file():
            raise LakeError(f"blob no encontrado: {blob!r}")
        return target.read_text(encoding="utf-8")

    def exists(self, blob):
        return self._path(blob).is_file()

    def list_blobs(self, prefix=""):
        if not self.root.exists():
            return []
        return sorted(
            str(p.relative_to(self.root))
            for p in self.root.rglob("*")
            if p.is_file() and str(p.relative_to(self.root)).startswith(prefix)
        )


class _AdlsStore:
    """El lago como contenedor real de ADLS Gen2, vía azure-storage-blob.

    El SDK solo se importa aquí dentro, cuando de verdad se va a
    hablar con Azure: todo lo demás del proyecto no sabe que existe.
    """

    def __init__(self, service_client, container):
        self._service = service_client
        self._container = service_client.get_container_client(container)

    def write_text(self, blob, text):
        try:
            self._container.upload_blob(
                blob, text.encode("utf-8"), overwrite=True
            )
        except Exception as exc:  # noqa: BLE001 - se traduce a LakeError
            raise LakeError(f"no se pudo escribir el blob {blob!r}: {exc}") from exc

    def read_text(self, blob):
        try:
            return self._container.download_blob(blob).readall().decode("utf-8")
        except Exception as exc:  # noqa: BLE001 - se traduce a LakeError
            raise LakeError(f"no se pudo leer el blob {blob!r}: {exc}") from exc

    def exists(self, blob):
        try:
            return self._container.get_blob_client(blob).exists()
        except Exception as exc:  # noqa: BLE001 - se traduce a LakeError
            raise LakeError(f"no se pudo verificar el blob {blob!r}: {exc}") from exc

    def list_blobs(self, prefix=""):
        try:
            return sorted(b.name for b in self._container.list_blobs(name_starts_with=prefix or None))
        except Exception as exc:  # noqa: BLE001 - se traduce a LakeError
            raise LakeError(f"no se pudo listar el prefijo {prefix!r}: {exc}") from exc


def _build_service_client(account=None, connection_string=None, key=None):
    """Construye el BlobServiceClient real a partir de la configuración.

    Prioridad: cadena de conexión, luego cuenta + clave. Si no hay
    nada con qué autenticarse, se dice claro qué falta en vez de
    intentar una conexión anónima que fallaría de forma críptica.
    """
    try:
        from azure.storage.blob import BlobServiceClient
    except ImportError as exc:
        raise LakeError(
            "el backend ADLS necesita el SDK de Azure: "
            "pip install azure-storage-blob"
        ) from exc
    if connection_string:
        return BlobServiceClient.from_connection_string(connection_string)
    if account and key:
        url = f"https://{account}.blob.core.windows.net"
        return BlobServiceClient(account_url=url, credential=key)
    raise LakeError(
        "falta la configuración de Azure: define "
        "AZURE_STORAGE_CONNECTION_STRING o bien AZURE_STORAGE_ACCOUNT "
        "y AZURE_STORAGE_KEY (ver el README, sección 'Apuntando a un "
        "ADLS Gen2 real')."
    )


class LakeClient:
    """El cliente del lago: lo único que el resto del proyecto toca.

    Se construye con un backend (``local`` o ``adls``) y un
    contenedor. Para pruebas se le puede inyectar un cliente de
    servicio falso (ver ``fakes.FakeBlobServiceClient``): así el ETL
    se prueba contra un lago sin red y sin cuenta.
    """

    def __init__(self, container=DEFAULT_CONTAINER, backend="local",
                 root=None, account=None, service_client=None):
        self.container = container
        self.backend = backend
        if backend == "local":
            if root is None:
                root = Path(__file__).resolve().parent.parent / "lake"
            self._store = _LocalStore(root)
        elif backend == "adls":
            if service_client is None:
                service_client = _build_service_client(account=account)
            self._store = _AdlsStore(service_client, container)
        else:
            raise LakeError(f"backend desconocido: {backend!r} (usa 'local' o 'adls')")

    @classmethod
    def from_env(cls, **overrides):
        """Construye el cliente desde variables de entorno.

        - ``AZURE_LAKE_BACKEND``: ``local`` (por defecto) o ``adls``.
        - ``AZURE_STORAGE_CONTAINER``: contenedor (por defecto ``credit-risk``).
        - ``AZURE_STORAGE_ACCOUNT``: cuenta de almacenamiento.
        - ``AZURE_STORAGE_CONNECTION_STRING``: cadena de conexión.
        - ``AZURE_STORAGE_KEY``: clave de la cuenta.
        - ``AZURE_LAKE_LOCAL_ROOT``: directorio del lago local.

        Los argumentos explícitos ganan a las variables de entorno.
        """
        backend = overrides.get("backend") or os.environ.get("AZURE_LAKE_BACKEND", "local")
        container = overrides.get("container") or os.environ.get(
            "AZURE_STORAGE_CONTAINER", DEFAULT_CONTAINER
        )
        if backend == "adls":
            connection_string = os.environ.get("AZURE_STORAGE_CONNECTION_STRING")
            account = overrides.get("account") or os.environ.get("AZURE_STORAGE_ACCOUNT")
            key = os.environ.get("AZURE_STORAGE_KEY")
            service_client = overrides.get("service_client")
            if service_client is None:
                service_client = _build_service_client(
                    account=account,
                    connection_string=connection_string,
                    key=key,
                )
            return cls(container=container, backend="adls",
                       service_client=service_client)
        root = overrides.get("root") or os.environ.get("AZURE_LAKE_LOCAL_ROOT")
        return cls(container=container, backend="local", root=root)

    def _resolve(self, path):
        """Resuelve una ruta: si trae contenedor, debe ser el del cliente."""
        container, blob = parse_lake_path(path)
        if container is not None and container != self.container:
            raise LakeError(
                f"la ruta apunta al contenedor {container!r} pero este "
                f"cliente trabaja con {self.container!r}"
            )
        return blob

    def write_text(self, path, text):
        self._store.write_text(self._resolve(path), text)

    def read_text(self, path):
        return self._store.read_text(self._resolve(path))

    def exists(self, path):
        return self._store.exists(self._resolve(path))

    def list_blobs(self, prefix=""):
        _container, prefix = parse_lake_path(prefix) if prefix else (None, "")
        return self._store.list_blobs(prefix)

    def upload_file(self, local_path, blob_path):
        text = Path(local_path).read_text(encoding="utf-8")
        self.write_text(blob_path, text)

    def download_file(self, blob_path, local_path):
        text = self.read_text(blob_path)
        target = Path(local_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
