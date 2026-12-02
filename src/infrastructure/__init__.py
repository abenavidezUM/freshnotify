"""Acceso a datos: conexiones y repositorios. Acá está todo el SQL y nada más:
qué es un dato válido y qué se hace con él lo deciden los servicios (src/servicios)."""

from .clients import (
    get_async_connection,
    get_sync_connection,
    get_async_redis_client,
    get_sync_redis_client,
    transaccion,
    transaccion_sync,
)
