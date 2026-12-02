"""
Conexiones a MariaDB.

- get_async_connection(): para el servidor (aiomysql), así esperar a la
  base no frena el event loop.
- get_sync_connection(): para los workers de Celery (PyMySQL), que no
  tienen event loop.

Las dos tienen autocommit. Lo que tiene que quedar todo o nada va dentro de
transaccion() / transaccion_sync(), que abren la transacción a mano.
"""

from contextlib import asynccontextmanager, contextmanager

import aiomysql
import pymysql

from src.shared.config import DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD


async def get_async_connection():
    """Conexión para el servidor. Con autocommit no quedan transacciones abiertas."""
    return await aiomysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        db=DB_NAME,
        autocommit=True,
    )


def get_sync_connection():
    """Conexión común (bloqueante) para los workers."""
    return pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        autocommit=True,
    )


# Si la conexión se cortó, el rollback también falla, pero da igual: MariaDB
# descarta sola la transacción que quedó sin commit. Se ignora ese error para
# que suba el original.

@asynccontextmanager
async def transaccion(conn):
    await conn.begin()
    try:
        yield
    except BaseException:
        try:
            await conn.rollback()
        except (pymysql.err.Error, OSError):
            pass
        raise
    await conn.commit()


@contextmanager
def transaccion_sync(conn):
    conn.begin()
    try:
        yield
    except BaseException:
        try:
            conn.rollback()
        except (pymysql.err.Error, OSError):
            pass
        raise
    conn.commit()
