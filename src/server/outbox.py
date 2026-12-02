"""
Relay del outbox: pasa a Celery las tareas que quedaron guardadas en la
tabla outbox (avisos de los lotes y mails de los vencimientos).

Por qué así y no encolando directo después del cambio: guardar el lote en
MariaDB y encolar el aviso en Redis son dos sistemas, y no hay una
transacción que abarque a los dos. Si el lote se confirmaba y Redis estaba
caído, el aviso se perdía. Ahora el aviso se guarda en la misma transacción
que el lote, y esta corrutina lo encola cuando puede: si Redis está caído,
espera en la tabla y sale cuando vuelve. Si el servidor se apaga, sale en
el próximo arranque.

Lo que puede pasar es que una tarea se encole dos veces (se encoló pero no
se llegó a marcar como enviada). Por eso se encola con el id del evento
(outbox-<id>) como id de la tarea: notificar_evento no guarda dos avisos con
el mismo id y enviar_mail_alertas no manda dos veces el mismo mail.

Es una sola corrutina y manda de a una, así que los avisos salen en el
orden en que se generaron.
"""

import asyncio

from src.shared import obtener_logger
from src.infrastructure import get_async_connection
from src.infrastructure.repositories import outbox as repo
from src.server import errores
from src.workers.tasks import notificar_evento, enviar_mail_alertas

logger = obtener_logger("servidor")

TAREAS = {t.name.rsplit(".", 1)[-1]: t for t in (notificar_evento, enviar_mail_alertas)}

# Cada cuánto se revisa la tabla aunque nadie avise: para lo que dejan los
# workers (los mails) y para reintentar lo que no salió porque Redis no estaba
INTERVALO = 5  # segundos
POR_VUELTA = 100


class RelayOutbox:

    def __init__(self, cola_tareas):
        self.cola_tareas = cola_tareas
        self._hay_nuevos = asyncio.Event()

    def despertar(self) -> None:
        """La llama el servidor después de un cambio ya confirmado, así el
        aviso sale enseguida y no en la próxima vuelta."""
        self._hay_nuevos.set()

    async def correr(self):
        """Hasta que se cancele la tarea (apagado del servidor)."""
        conn = None
        while True:
            self._hay_nuevos.clear()
            try:
                if conn is None:
                    conn = await get_async_connection()
                await self._vaciar(conn)
            except errores.ERRORES_BASE as e:
                logger.error(f"[outbox] base de datos no disponible ({e}). Reintento en {INTERVALO} s")
                if conn is not None:
                    conn.close()
                conn = None
            except Exception:
                # Que un error raro no deje al servidor sin relay
                logger.exception("[outbox] error inesperado")
            try:
                await asyncio.wait_for(self._hay_nuevos.wait(), INTERVALO)
            except TimeoutError:
                pass

    async def _vaciar(self, conn) -> None:
        """Encola los pendientes en orden. Si uno no sale (Redis caído) corta
        ahí, para no adelantar a los que siguen, y espera a la próxima vuelta."""
        while True:
            eventos = await repo.pendientes(conn, POR_VUELTA)
            if not eventos:
                return
            for evento in eventos:
                tarea = TAREAS[evento["tarea"]]
                if not await self.cola_tareas.encolar(tarea, *evento["argumentos"],
                                                      task_id=f"outbox-{evento['id']}"):
                    logger.warning(f"[outbox] Redis no responde, quedan pendientes. "
                                   f"Reintento en {INTERVALO} s")
                    return
                # Se marca de a uno: si después se corta la base, a lo sumo se
                # repite el último, y eso no duplica nada
                await repo.marcar_enviado(conn, evento["id"])
            if len(eventos) < POR_VUELTA:
                return
