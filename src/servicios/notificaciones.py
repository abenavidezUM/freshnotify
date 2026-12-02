"""Historial de notificaciones de una sucursal."""

from src.infrastructure.repositories import notificaciones as repo

LIMITE_HISTORIAL = 50


async def ver(conn, supermercado_id: int, solo_no_leidas: bool = False) -> dict:
    """Las últimas (más nuevas primero). Las que se muestran quedan leídas."""
    filas = await repo.ultimas(conn, supermercado_id, solo_no_leidas, LIMITE_HISTORIAL)
    await repo.marcar_leidas(conn, [f["id"] for f in filas])
    return {
        "ok": True,
        "notificaciones": [
            {
                "tipo": f["tipo"],
                "mensaje": f["mensaje"],
                "leida": bool(f["leida"]),
                "fecha": f["creado_en"].strftime("%Y-%m-%d %H:%M"),
            }
            for f in filas
        ],
    }
