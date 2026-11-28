"""Un lago de datos de riesgo de crédito sobre Azure Data Lake Storage Gen2.

El protagonista aquí es el lago: ADLS Gen2 guarda la cartera por zonas
(Bronce -> Plata -> Oro) y este paquete es la forma de escribir y leer
esas zonas, ya sea contra una cuenta real de Azure o contra un
directorio local o un falso en memoria cuando no hay suscripción.

Las tres capas del proyecto (las mismas de sus hermanos):

- Cliente:      ``lake`` (el cliente del lago), ``fakes`` (el lago
  de mentira para pruebas), ``cli`` (la línea de comandos).
- Reglas:       ``etl`` (validación, pérdida esperada, agregados).
  No sabe nada de Azure: trabaja con filas y con un almacén que
  se le pasa por fuera.
- Consultas:    ``queries`` (preguntas sobre el Oro ya calculado).

La regla de dirección es la de siempre: las reglas no importan al
cliente ni al SDK de Azure, y el cliente no decide qué es una fila
válida ni cuánto vale la pérdida esperada.

Los submódulos se importan por su nombre (``from azure_lake import
etl``); este ``__init__`` no los importa por adelantado, para que
``python -m azure_lake.cli`` y ``python -m azure_lake.queries``
corran limpios como programas principales.
"""
