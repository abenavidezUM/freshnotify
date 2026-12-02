"""
Tabla supermercados: lo que usa el servidor al conectar una sucursal y lo
del monitor (alta, listado, activar/desactivar, estadísticas). Las reglas
(umbral válido, contraseña, mensajes) están en src/servicios/supermercados.py.
"""

import aiomysql
import pymysql.err


async def buscar_por_nombre(conn, nombre: str) -> dict | None:
    """Sin importar mayúsculas. Trae también el password_hash para verificarlo
    en el pool de login."""
    async with conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            """
            SELECT id, nombre, password_hash, activo, umbral_dias
            FROM supermercados
            WHERE LOWER(nombre) = LOWER(%s)
            """,
            (nombre,),
        )
        return await cur.fetchone()


async def resumen(conn, supermercado_id: int) -> dict:
    """Lotes activos, por vencer, vencidos y notificaciones sin leer."""
    async with conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            """
            SELECT
                s.umbral_dias,
                COUNT(l.id)                                            AS total_lotes,
                COALESCE(SUM(l.fecha_vencimiento <  CURDATE()), 0)     AS vencidos,
                COALESCE(SUM(l.fecha_vencimiento >= CURDATE()
                    AND l.fecha_vencimiento <= DATE_ADD(CURDATE(), INTERVAL s.umbral_dias DAY)), 0)
                                                                       AS por_vencer
            FROM supermercados s
            LEFT JOIN lotes l ON l.supermercado_id = s.id AND l.activo = TRUE
            WHERE s.id = %s
            GROUP BY s.id
            """,
            (supermercado_id,),
        )
        fila = await cur.fetchone()

        await cur.execute(
            "SELECT COUNT(*) AS n FROM notificaciones WHERE supermercado_id = %s AND leida = FALSE",
            (supermercado_id,),
        )
        fila["notificaciones_no_leidas"] = (await cur.fetchone())["n"]
    return fila


async def insertar(conn, nombre: str, password_hash: str, umbral_dias: int, email: str | None) -> bool:
    """False si ya hay uno con ese nombre."""
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                "INSERT INTO supermercados (nombre, password_hash, umbral_dias, email) "
                "VALUES (%s, %s, %s, %s)",
                (nombre, password_hash, umbral_dias, email),
            )
    except pymysql.err.IntegrityError as e:
        if e.args[0] == 1062:  # clave duplicada
            return False
        raise
    return True


async def listar(conn) -> list[dict]:
    async with conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            """
            SELECT s.nombre, s.umbral_dias, s.activo, s.email,
                   COUNT(l.id) AS lotes_activos
            FROM supermercados s
            LEFT JOIN lotes l ON l.supermercado_id = s.id AND l.activo = TRUE
            GROUP BY s.id
            ORDER BY s.nombre
            """
        )
        return list(await cur.fetchall())


async def cambiar_activo(conn, nombre: str, activo: bool) -> int:
    """Devuelve cuántas filas cambió (0: no existe o ya estaba así)."""
    async with conn.cursor() as cur:
        await cur.execute(
            "UPDATE supermercados SET activo = %s WHERE LOWER(nombre) = LOWER(%s)",
            (activo, nombre),
        )
        return cur.rowcount


async def estadisticas(conn) -> dict:
    async with conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM supermercados)                          AS supermercados,
                (SELECT COUNT(*) FROM supermercados WHERE activo = TRUE)      AS supermercados_activos,
                (SELECT COUNT(*) FROM lotes WHERE activo = TRUE)              AS lotes_activos,
                (SELECT COUNT(*) FROM lotes
                  WHERE activo = FALSE AND motivo_baja = 'vencido_automatico') AS bajas_automaticas,
                (SELECT COUNT(*) FROM notificaciones)                         AS notificaciones,
                (SELECT COUNT(*) FROM notificaciones WHERE leida = FALSE)     AS notificaciones_sin_leer
            """
        )
        return await cur.fetchone()
