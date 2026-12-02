"""Tabla notificaciones, del lado del servidor: el historial de cada sucursal."""

import aiomysql


async def ultimas(conn, supermercado_id: int, solo_no_leidas: bool, limite: int) -> list[dict]:
    """Las más nuevas primero."""
    filtro = "AND leida = FALSE" if solo_no_leidas else ""
    async with conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            f"""
            SELECT id, tipo, mensaje, leida, creado_en
            FROM notificaciones
            WHERE supermercado_id = %s {filtro}
            ORDER BY creado_en DESC
            LIMIT %s
            """,
            (supermercado_id, limite),
        )
        return list(await cur.fetchall())


async def marcar_leidas(conn, ids: list[int]) -> None:
    if not ids:
        return
    marcadores = ", ".join(["%s"] * len(ids))
    async with conn.cursor() as cur:
        await cur.execute(f"UPDATE notificaciones SET leida = TRUE WHERE id IN ({marcadores})", ids)
