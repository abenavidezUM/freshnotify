"""
Revisión de vencimientos de una sucursal. La corre el worker (es
sincrónico, con PyMySQL).

Reglas:
- lote activo que vence dentro del umbral de la sucursal → alerta, una por
  lote y por día
- lote activo ya vencido → baja automática y alerta

Se puede correr a la vez que otra revisión de la misma sucursal (otro
worker, o una pasada que se forzó desde el monitor) sin repetir avisos, y
por lo mismo se puede reintentar entera.
"""

from src.infrastructure import transaccion_sync
from src.infrastructure.repositories import sync_workers as repo


def mensaje_por_vencer(lote: dict) -> str:
    dias = int(lote["dias_restantes"])
    cuando = "HOY" if dias == 0 else f"en {dias} día(s)"
    return f"⚠ El lote {lote['codigo']} ({lote['producto']}, {lote['cantidad']} u.) vence {cuando}."


def mensaje_vencido(lote: dict) -> str:
    return (
        f"✗ El lote {lote['codigo']} ({lote['producto']}, {lote['cantidad']} u.) "
        f"VENCIÓ y fue dado de baja automáticamente. Retirar de góndola."
    )


def revisar_sucursal(conn, supermercado_id: int) -> tuple[dict, list[tuple[str, str]]] | None:
    """Guarda las alertas nuevas y da de baja los vencidos. Devuelve la
    sucursal y los avisos nuevos (tipo, mensaje), para publicarlos y
    mandarlos por mail; None si la sucursal no existe o está desactivada
    (la pudieron desactivar mientras la tarea esperaba en la cola)."""
    sm = repo.supermercado_activo(conn, supermercado_id)
    if sm is None:
        return None
    nuevos = []

    for lote in repo.lotes_por_vencer(conn, sm["id"], sm["umbral_dias"]):
        mensaje = mensaje_por_vencer(lote)
        # La clave y el UNIQUE de la tabla deciden si ya se avisó hoy
        if repo.crear_notificacion(conn, sm["id"], "vencimiento_proximo", mensaje,
                                   clave=f"proximo:{lote['codigo']}", diaria=True):
            nuevos.append(("vencimiento_proximo", mensaje))

    for lote in repo.lotes_vencidos(conn, sm["id"]):
        mensaje = mensaje_vencido(lote)
        # La baja y su aviso, las dos cosas o ninguna: si la base se cae en el
        # medio, sin transacción quedaría el lote dado de baja y sin aviso, y
        # al reintentar ya no estaría activo, así que nadie avisaría nunca
        with transaccion_sync(conn):
            if repo.dar_baja_vencido(conn, lote["id"]):
                repo.crear_notificacion(conn, sm["id"], "lote_vencido", mensaje)
                nuevos.append(("lote_vencido", mensaje))

    return sm, nuevos
