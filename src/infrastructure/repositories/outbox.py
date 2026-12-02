"""
Tabla outbox, del lado del servidor (aiomysql). Los workers usan las
versiones sincrónicas de sync_workers.py.
"""

import json

import aiomysql


async def registrar_evento(conn, supermercado_id: int, tarea: str, argumentos: list) -> None:
    """Tiene que ir en la misma transacción que el cambio que lo genera."""
    async with conn.cursor() as cur:
        await cur.execute(
            "INSERT INTO outbox (supermercado_id, tarea, argumentos) VALUES (%s, %s, %s)",
            (supermercado_id, tarea, json.dumps(argumentos, ensure_ascii=False)),
        )


async def pendientes(conn, limite: int) -> list[dict]:
    """Los que no se encolaron todavía, en el orden en que se generaron."""
    async with conn.cursor(aiomysql.DictCursor) as cur:
        await cur.execute(
            "SELECT id, tarea, argumentos FROM outbox WHERE enviado_en IS NULL ORDER BY id LIMIT %s",
            (limite,),
        )
        filas = await cur.fetchall()
    return [{**f, "argumentos": json.loads(f["argumentos"])} for f in filas]


async def marcar_enviado(conn, evento_id: int) -> None:
    async with conn.cursor() as cur:
        await cur.execute("UPDATE outbox SET enviado_en = NOW() WHERE id = %s", (evento_id,))
