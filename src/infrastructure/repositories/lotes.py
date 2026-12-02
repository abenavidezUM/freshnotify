"""
Tabla lotes. Solo las consultas: qué es un lote válido y qué se le contesta
a la sucursal está en src/servicios/lotes.py.

Todas reciben el supermercado_id de la sesión, así cada sucursal solo toca
sus propios lotes. Las bajas son lógicas (activo = FALSE con un motivo),
nunca se hace DELETE.
"""

import aiomysql
import pymysql.err

# Lo que se puede cambiar de un lote. El SET del UPDATE se arma con estos
# nombres, así que no puede entrar otro.
COLUMNAS_EDITABLES = ("producto", "categoria", "cantidad", "fecha_vencimiento")

_SELECT_LOTE = """
    SELECT codigo, producto, categoria, cantidad, fecha_vencimiento,
           DATEDIFF(fecha_vencimiento, CURDATE()) AS dias_restantes
    FROM lotes
"""


async def insertar_lote(conn, supermercado_id: int, codigo: str, producto: str,
                        categoria: str, cantidad: int, fecha_vencimiento) -> bool:
    """False si el código ya existe en la sucursal (UNIQUE supermercado_id, codigo)."""
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO lotes (supermercado_id, codigo, producto, categoria, cantidad, fecha_vencimiento)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (supermercado_id, codigo, producto, categoria, cantidad, fecha_vencimiento),
            )
    except pymysql.err.IntegrityError as e:
        if e.args[0] == 1062:  # clave duplicada
            return False
        raise
    return True


async def lotes_activos(conn, supermercado_id: int) -> list[dict]:
    """Primero los que vencen antes."""
    async with conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            _SELECT_LOTE + "WHERE supermercado_id = %s AND activo = TRUE ORDER BY fecha_vencimiento ASC",
            (supermercado_id,),
        )
        return list(await cur.fetchall())


async def lote_activo(conn, supermercado_id: int, codigo: str) -> dict | None:
    async with conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            _SELECT_LOTE + "WHERE supermercado_id = %s AND codigo = %s AND activo = TRUE",
            (supermercado_id, codigo),
        )
        return await cur.fetchone()


async def actualizar_lote(conn, supermercado_id: int, codigo: str, cambios: dict) -> int:
    """Cambia las columnas de `cambios` en el lote activo. Devuelve cuántas
    filas cambió (0: no hay un lote activo con ese código). Los valores van
    siempre como parámetros, nunca pegados en el SQL."""
    if not set(cambios) <= set(COLUMNAS_EDITABLES):
        raise ValueError(f"Columnas no editables: {set(cambios) - set(COLUMNAS_EDITABLES)}")
    async with conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE lotes SET {', '.join(f'{c} = %s' for c in cambios)}
            WHERE supermercado_id = %s AND codigo = %s AND activo = TRUE
            """,
            (*cambios.values(), supermercado_id, codigo),
        )
        return cur.rowcount


async def dar_baja_manual(conn, supermercado_id: int, codigo: str) -> int:
    """El lote queda en la tabla con motivo 'eliminado_manual'. Devuelve cuántas filas cambió."""
    async with conn.cursor() as cur:
        await cur.execute(
            """
            UPDATE lotes SET activo = FALSE, motivo_baja = 'eliminado_manual'
            WHERE supermercado_id = %s AND codigo = %s AND activo = TRUE
            """,
            (supermercado_id, codigo),
        )
        return cur.rowcount
