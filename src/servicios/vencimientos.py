"""
Revisión de vencimientos de una sucursal. La corre el worker (es
sincrónico, con PyMySQL).

Reglas:
- lote activo que vence dentro del umbral de la sucursal → alerta, una por
  lote y por día
- lote activo ya vencido → baja automática y alerta
- si hubo avisos nuevos y la sucursal tiene mail → un mail con todos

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
    """Guarda las alertas nuevas, da de baja los vencidos y deja el mail en
    el outbox. Devuelve la sucursal y los avisos nuevos (tipo, mensaje) para
    publicarlos; None si la sucursal no existe o está desactivada (la pudieron
    desactivar mientras la tarea esperaba en la cola).

    Toda la pasada es una transacción. Si se corta en el medio no queda nada
    a medias que el reintento ya no vea: ni un lote dado de baja sin su aviso
    (el reintento no lo vería activo y nadie avisaría nunca), ni avisos
    guardados sin su mail (el reintento los vería ya guardados y no los
    mandaría).
    """
    sm = repo.supermercado_activo(conn, supermercado_id)
    if sm is None:
        return None
    nuevos = []

    with transaccion_sync(conn):
        for lote in repo.lotes_por_vencer(conn, sm["id"], sm["umbral_dias"]):
            mensaje = mensaje_por_vencer(lote)
            # La clave y el UNIQUE de la tabla deciden si ya se avisó hoy
            if repo.crear_notificacion(conn, sm["id"], "vencimiento_proximo", mensaje,
                                       clave=f"proximo:{lote['codigo']}", diaria=True):
                nuevos.append(("vencimiento_proximo", mensaje))

        for lote in repo.lotes_vencidos(conn, sm["id"]):
            mensaje = mensaje_vencido(lote)
            if repo.dar_baja_vencido(conn, lote["id"]):
                repo.crear_notificacion(conn, sm["id"], "lote_vencido", mensaje)
                nuevos.append(("lote_vencido", mensaje))

        if nuevos and sm["email"]:
            repo.registrar_evento(conn, sm["id"], "enviar_mail_alertas",
                                  [sm["email"], sm["nombre"], [m for _, m in nuevos]])

    return sm, nuevos
