"""
Conexión a las bases de datos PostgreSQL
Usando databases para operaciones async

Java tiene 2 bases de datos:
  - lazoexpresscore:    ct_movimientos, ct_medios_pagos, ct_bodegas_productos, ...
  - lazoexpressregistry: productos, bodegas_productos, grupos, medios_pagos, ...
"""
from databases import Database
from app.config import settings

_POOL_OPTIONS = {
    "min_size": 1,
    "max_size": 5,
    "max_inactive_connection_lifetime": 60,
    "ssl": False,
}

# Base de datos core (ct_movimientos, ventas, etc.)
database = Database(settings.database_url, **_POOL_OPTIONS)

# Base de datos registry (productos, bodegas, grupos, canastilla)
database_registry = Database(settings.database_registry_url, **_POOL_OPTIONS)

async def get_db():
    """Dependency para obtener la conexión a la DB core"""
    return database
