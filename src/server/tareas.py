"""
Encolar tareas de Celery desde el servidor sin frenar el event loop.

.delay() es bloqueante: habla con Redis por un socket común. Con Redis bien
tarda menos de un milisegundo y no se nota, pero si Redis está caído Celery
reintenta conectarse durante varios segundos, y mientras tanto el event loop
está parado: ninguna sucursal recibe respuesta, ni siquiera la que acaba de
guardar un lote (que ya está en la base).

Por eso se encola desde un thread aparte. Es uno solo para que los avisos
salgan en el mismo orden en que se generaron.

Además se encola con ignore_result=True: el servidor nunca espera el
resultado de una tarea, y si no se lo pide, Celery no se suscribe al result
backend. Con Redis caído esa suscripción reintentaba ~19 s antes de fallar;
sin ella el error llega en menos de un segundo.

Cierre del thread: a un thread no se lo puede cortar desde afuera, y Python
espera a que termine antes de salir del proceso. Si Redis no rechaza la
conexión sino que no contesta (red caída, contenedor colgado), sin timeouts
apply_async() se quedaba esperando para siempre: el servidor logueaba
"Servidor detenido" pero el proceso seguía vivo hasta que Redis volviera,
y en Docker lo terminaba matando el SIGKILL. Por eso el thread usa su propia
conexión con timeouts: cada envío termina, bien o mal, en pocos segundos, y
cerrar() puede esperarlo.
"""

import asyncio
from concurrent.futures import ThreadPoolExecutor

from src.shared import obtener_logger
from src.workers.celery_app import app

logger = obtener_logger("servidor")

# Si Redis no contesta, cada conexión o lectura se corta a los 2 s. Se
# reintenta una vez, por si la conexión que estaba abierta quedó vieja porque
# Redis se reinició. Medido con Redis pausado: falla a los ~6 s. Con Redis
# caído (conexión rechazada) falla enseguida.
TIMEOUT_SOCKET = 2  # segundos
REINTENTOS_ENCOLAR = {"max_retries": 1}


def _describir(tarea, args) -> str:
    return f"{tarea.name.rsplit('.', 1)[-1]}{args}"


class ColaTareas:

    def __init__(self):
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="encolar")
        # La usa solo el thread (las conexiones de kombu no se comparten entre
        # threads). No se conecta hasta el primer envío.
        self._conexion = app.connection_for_write(transport_options={
            "socket_timeout": TIMEOUT_SOCKET, "socket_connect_timeout": TIMEOUT_SOCKET,
        })

    def _enviar(self, tarea, args, task_id) -> None:
        """Corre en el thread."""
        tarea.apply_async(args, task_id=task_id, ignore_result=True, connection=self._conexion,
                          retry_policy=REINTENTOS_ENCOLAR)

    async def encolar(self, tarea, *args, task_id: str | None = None) -> bool:
        """Encola y espera a que Redis la reciba. False si no se pudo.
        task_id fija el id de la tarea en Celery (el relay usa el del evento
        del outbox, así una tarea encolada dos veces es la misma).
        No hace falta un wait_for: el envío ya tiene su propio límite. Antes
        había uno, y cortaba la espera pero no el envío: se logueaba "no se
        pudo encolar" y la tarea salía igual cuando Redis volvía."""
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(self._executor, self._enviar, tarea, args, task_id)
            return True
        except asyncio.CancelledError:
            # O cerrar() la sacó de la fila antes de que se mandara, o se
            # canceló al que esperaba mientras se mandaba (en ese caso pudo
            # llegar igual). Si venía del outbox, ahí sigue pendiente.
            logger.error(f"No se confirmó que se encoló {_describir(tarea, args)}: el servidor se apagó")
            raise
        except Exception as e:  # kombu tira distintos errores según dónde falló la conexión
            # Con un timeout no se sabe si llegó: el pedido pudo quedar en el
            # socket y Redis procesarlo al volver (pasa con Redis pausado).
            # Si llega dos veces no importa: las tareas no repiten avisos ni
            # mails con el mismo id.
            logger.error(f"No se pudo confirmar que se encoló {_describir(tarea, args)}: {e!r}")
            return False

    async def cerrar(self) -> None:
        """Cierra el thread. cancel_futures saca de la fila lo que no empezó
        (lo que venía del outbox sigue pendiente ahí y sale en el próximo
        arranque). El envío que está en curso no se puede cortar, pero
        termina en unos segundos por los timeouts. Se lo espera desde otro
        thread para no frenar el loop."""
        await asyncio.to_thread(self._executor.shutdown, wait=True, cancel_futures=True)
        self._conexion.release()
