"""Piezas del servidor que se prueban solas: sesiones, la cola de tareas y
el relay del outbox."""

import asyncio
import threading
import time

from src.server import outbox, tareas
from src.server.sesiones import GestorSesiones
from src.server.tareas import ColaTareas
from src.shared.protocol import recibir_mensaje
from tests.conftest import WriterFalso, lector


# --- Sesiones ---

def test_una_sesion_por_sucursal():
    sesiones = GestorSesiones()
    assert sesiones.registrar(1, "Super Vea", WriterFalso())
    assert not sesiones.registrar(1, "Super Vea", WriterFalso())  # segundo login
    assert sesiones.registrar(2, "Atomo", WriterFalso())
    assert sorted(sesiones.nombres()) == ["Atomo", "Super Vea"]

    sesiones.quitar(1)
    assert not sesiones.esta_conectada(1)
    assert sesiones.registrar(1, "Super Vea", WriterFalso())  # después de salir, puede volver


def test_cerrar_todas_avisa_y_cierra():
    async def caso():
        sesiones = GestorSesiones()
        writers = [WriterFalso(), WriterFalso()]
        for i, w in enumerate(writers):
            sesiones.registrar(i, f"S{i}", w)
        await sesiones.cerrar_todas("Me apago")
        for w in writers:
            assert w.cerrado
            aviso = await recibir_mensaje(lector(w.datos))
            assert aviso["tipo"] == "notificacion" and aviso["mensaje"] == "Me apago"
    asyncio.run(caso())


# --- Cola de tareas ---

class TareaFalsa:
    """Imita una tarea de Celery: apply_async puede tardar o fallar."""

    name = "tarea_falsa"

    def __init__(self, demora=0.0, error=None):
        self.demora, self.error = demora, error
        self.recibidas = []
        self.opciones = []

    def apply_async(self, args, **opciones):
        time.sleep(self.demora)  # bloqueante, como el .delay() real con Redis caído
        if self.error:
            raise self.error
        self.recibidas.append(args)
        self.opciones.append(opciones)


def test_encola_sin_pedir_resultado():
    async def caso():
        cola, tarea = ColaTareas(), TareaFalsa()
        assert await cola.encolar(tarea, 7, "lote_creado")
        assert tarea.recibidas == [(7, "lote_creado")]
        # Sin ignore_result, Celery se suscribe al result backend y con Redis
        # caído tarda ~19 s en fallar
        assert tarea.opciones[0]["ignore_result"] is True
        assert tarea.opciones[0]["task_id"] is None  # Celery le pone uno
        await cola.cerrar()
    asyncio.run(caso())


def test_la_conexion_tiene_timeouts():
    # Sin timeouts, con Redis que no contesta el envío no termina nunca y el
    # proceso no puede salir (Python espera al thread)
    async def caso():
        cola, tarea = ColaTareas(), TareaFalsa()
        await cola.encolar(tarea)
        opciones = tarea.opciones[0]["connection"].transport_options
        assert opciones["socket_timeout"] == tareas.TIMEOUT_SOCKET
        assert opciones["socket_connect_timeout"] == tareas.TIMEOUT_SOCKET
        await cola.cerrar()
    asyncio.run(caso())


def test_si_falla_devuelve_false():
    async def caso():
        cola = ColaTareas()
        assert not await cola.encolar(TareaFalsa(error=ConnectionError("Redis caído")))
        await cola.cerrar()
    asyncio.run(caso())


def test_cerrar_espera_al_thread_y_descarta_lo_que_no_salio(monkeypatch, caplog):
    monkeypatch.setattr(tareas.logger, "propagate", True)  # para que lo vea caplog

    async def caso():
        cola, tarea = ColaTareas(), TareaFalsa(demora=0.3)
        envios = [asyncio.create_task(cola.encolar(tarea, i)) for i in range(5)]
        await asyncio.sleep(0.05)  # el primero ya se está mandando
        await cola.cerrar()
        # El que estaba en curso terminó; los otros cuatro no se mandaron
        # ni se van a mandar después
        assert tarea.recibidas == [(0,)]
        resultados = await asyncio.gather(*envios, return_exceptions=True)
        assert resultados[0] is True
        assert all(isinstance(r, asyncio.CancelledError) for r in resultados[1:])
        assert not any(h.name.startswith("encolar") for h in threading.enumerate())
    asyncio.run(caso())
    descartados = {r.message for r in caplog.records if "el servidor se apagó" in r.message}
    assert descartados == {f"No se confirmó que se encoló tarea_falsa({i},): el servidor se apagó"
                           for i in range(1, 5)}


def test_encolar_no_frena_el_event_loop():
    # Mientras el encolado está trabado 0,5 s, el loop sigue atendiendo
    async def caso():
        cola = ColaTareas()
        vueltas = 0

        async def otro_cliente():
            nonlocal vueltas
            while True:
                vueltas += 1
                await asyncio.sleep(0.01)

        atencion = asyncio.create_task(otro_cliente())
        await cola.encolar(TareaFalsa(demora=0.5))
        atencion.cancel()
        assert vueltas > 20  # con el loop bloqueado serían 1 o 2
        await cola.cerrar()
    asyncio.run(caso())


def test_los_envios_salen_en_orden():
    async def caso():
        cola, tarea = ColaTareas(), TareaFalsa(demora=0.005)
        await asyncio.gather(*(cola.encolar(tarea, i) for i in range(20)))
        await cola.cerrar()
        assert [args[0] for args in tarea.recibidas] == list(range(20))
    asyncio.run(caso())


def test_un_solo_thread_para_encolar():
    async def caso():
        cola, hilos = ColaTareas(), set()

        class Registra(TareaFalsa):
            def apply_async(self, args, **opciones):
                hilos.add(threading.current_thread().name)

        await asyncio.gather(*(cola.encolar(Registra(), i) for i in range(10)))
        await cola.cerrar()
        assert len(hilos) == 1
    asyncio.run(caso())


# --- Relay del outbox ---

class OutboxFalso:
    """Imita el repositorio del outbox con una lista en memoria."""

    def __init__(self, n):
        self.eventos = [{"id": i, "tarea": "notificar_evento", "argumentos": [1, "lote_creado", f"aviso {i}"],
                         "enviado": False} for i in range(1, n + 1)]

    async def pendientes(self, conn, limite):
        return [e for e in self.eventos if not e["enviado"]][:limite]

    async def marcar_enviado(self, conn, evento_id):
        self.eventos[evento_id - 1]["enviado"] = True


class ColaFalsa:
    """Imita ColaTareas.encolar: con falla_desde=N, a partir del envío N
    devuelve False, como con Redis caído."""

    def __init__(self, falla_desde=None):
        self.falla_desde = falla_desde
        self.enviados = []

    async def encolar(self, tarea, *args, task_id=None):
        if self.falla_desde is not None and len(self.enviados) + 1 >= self.falla_desde:
            return False
        self.enviados.append((task_id, args[2]))
        return True


def test_relay_encola_en_orden_con_el_id_del_evento(monkeypatch):
    repo = OutboxFalso(3)
    monkeypatch.setattr(outbox, "repo", repo)
    cola = ColaFalsa()
    asyncio.run(outbox.RelayOutbox(cola)._vaciar(None))
    # El id de la tarea es el del evento: si se encola dos veces, los workers
    # se dan cuenta de que es la misma
    assert cola.enviados == [("outbox-1", "aviso 1"), ("outbox-2", "aviso 2"), ("outbox-3", "aviso 3")]
    assert all(e["enviado"] for e in repo.eventos)


def test_relay_con_redis_caido_deja_los_avisos_pendientes(monkeypatch):
    repo = OutboxFalso(3)
    monkeypatch.setattr(outbox, "repo", repo)
    cola = ColaFalsa(falla_desde=2)
    relay = outbox.RelayOutbox(cola)

    asyncio.run(relay._vaciar(None))
    # Sale el primero; el segundo falla y el tercero no se adelanta
    assert cola.enviados == [("outbox-1", "aviso 1")]
    assert [e["enviado"] for e in repo.eventos] == [True, False, False]

    cola.falla_desde = None  # vuelve Redis
    asyncio.run(relay._vaciar(None))
    assert [t for t, _ in cola.enviados] == ["outbox-1", "outbox-2", "outbox-3"]
    assert all(e["enviado"] for e in repo.eventos)


def test_despertar_al_relay_no_espera_al_intervalo(monkeypatch):
    repo = OutboxFalso(0)
    monkeypatch.setattr(outbox, "repo", repo)
    monkeypatch.setattr(outbox, "INTERVALO", 30)

    async def conexion_falsa():
        return None
    monkeypatch.setattr(outbox, "get_async_connection", conexion_falsa)

    async def caso():
        cola = ColaFalsa()
        relay = outbox.RelayOutbox(cola)
        corriendo = asyncio.create_task(relay.correr())
        await asyncio.sleep(0.05)  # ya vació (no había nada) y está esperando
        repo.eventos.append({"id": 1, "tarea": "notificar_evento",
                             "argumentos": [1, "lote_creado", "nuevo"], "enviado": False})
        relay.despertar()
        await asyncio.sleep(0.05)
        corriendo.cancel()
        await asyncio.gather(corriendo, return_exceptions=True)
        assert cola.enviados == [("outbox-1", "nuevo")]
    asyncio.run(caso())
