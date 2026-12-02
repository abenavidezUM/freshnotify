"""Tareas de Celery contra MariaDB y Redis reales: que se puedan repetir o
reintentar sin duplicar avisos ni bajas. Se corren acá mismo (apply), sin
worker."""

import uuid
from unittest import mock

import pymysql.err
import pytest
import redis.exceptions

from src.infrastructure import get_sync_connection, get_sync_redis_client
from src.infrastructure.repositories import sync_workers as repo
from src.servicios import vencimientos
from src.workers import tasks
from tests.conftest import borrar_sucursal

pytestmark = pytest.mark.integracion

NOMBRE = "Prueba Pytest Tareas"


@pytest.fixture
def sucursal(sql):
    borrar_sucursal(sql, NOMBRE)
    sql("INSERT INTO supermercados (nombre, umbral_dias) VALUES (%s, 7)", (NOMBRE,))
    yield sql("SELECT id FROM supermercados WHERE nombre = %s", (NOMBRE,))[0][0]
    borrar_sucursal(sql, NOMBRE)


def agregar_lote(sql, sm, codigo, dias):
    sql("INSERT INTO lotes (supermercado_id, codigo, producto, cantidad, fecha_vencimiento) "
        "VALUES (%s, %s, 'Yogur', 4, CURDATE() + INTERVAL %s DAY)", (sm, codigo, dias))
    return sql("SELECT id FROM lotes WHERE supermercado_id = %s AND codigo = %s", (sm, codigo))[0][0]


def avisos(sql, sm, tipo):
    return sql("SELECT clave FROM notificaciones WHERE supermercado_id = %s AND tipo = %s", (sm, tipo))


def test_notificar_evento_reintenta_sin_duplicar(sql, sucursal):
    # Se guarda el aviso, falla el publish (Redis caído) y la tarea se
    # reintenta: el segundo intento no tiene que volver a guardarlo
    real = get_sync_redis_client
    publicados, intentos = [], []

    def redis_que_falla_una_vez():
        cliente = real()

        def publish(canal, datos):
            intentos.append(datos)
            if len(intentos) == 1:
                raise redis.exceptions.ConnectionError("Redis caído (simulado)")
            publicados.append(datos)
        cliente.publish = publish
        return cliente

    with mock.patch.object(tasks, "get_sync_redis_client", redis_que_falla_una_vez), \
         mock.patch.object(tasks.notificar_evento, "retry_backoff", False):
        tarea_id = str(uuid.uuid4())
        r = tasks.notificar_evento.apply(args=(sucursal, "lote_creado", "Lote X creado"),
                                         task_id=tarea_id)

    assert r.successful()
    assert avisos(sql, sucursal, "lote_creado") == ((f"evento:{tarea_id}",),)
    assert len(publicados) == 1


def test_error_que_no_es_transitorio_no_se_reintenta(sucursal):
    with mock.patch.object(tasks.repo, "crear_notificacion", side_effect=ValueError("bug")) as m:
        r = tasks.notificar_evento.apply(args=(sucursal, "lote_creado", "otro"))
    assert r.failed() and m.call_count == 1


def test_alerta_de_vencimiento_una_vez_por_dia(sql, sucursal):
    agregar_lote(sql, sucursal, "PRONTO-1", 2)
    primera = tasks.verificar_sucursal.apply(args=(sucursal,)).result
    segunda = tasks.verificar_sucursal.apply(args=(sucursal,)).result
    assert primera["alertas"] == 1 and segunda["alertas"] == 0
    assert len(avisos(sql, sucursal, "vencimiento_proximo")) == 1


def test_dos_inserts_de_la_misma_clave(sql, sucursal):
    # Lo que pasa cuando dos workers revisan la misma sucursal a la vez:
    # el UNIQUE deja pasar uno solo
    conn = get_sync_connection()
    try:
        args = (conn, sucursal, "vencimiento_proximo", "aviso")
        assert repo.crear_notificacion(*args, clave="proximo:X", diaria=True)
        assert not repo.crear_notificacion(*args, clave="proximo:X", diaria=True)
    finally:
        conn.close()


def test_baja_y_aviso_van_juntos(sql, sucursal):
    # Si la conexión se corta entre la baja y el aviso, se deshacen los dos,
    # así el reintento vuelve a ver el lote activo y avisa
    lote_id = agregar_lote(sql, sucursal, "VENC-1", -1)
    conn = get_sync_connection()
    cursor_real = conn.cursor

    class CursorQueFallaEnElInsert:
        def __init__(self, *args):
            self.c = cursor_real(*args)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.c.close()

        def __getattr__(self, nombre):  # rowcount, fetchall, etc.
            return getattr(self.c, nombre)

        def execute(self, consulta, args=None):
            if consulta.lstrip().startswith("INSERT"):
                raise pymysql.err.OperationalError(2013, "Lost connection (simulado)")
            return self.c.execute(consulta, args)

    conn.cursor = CursorQueFallaEnElInsert
    with pytest.raises(pymysql.err.OperationalError):
        vencimientos.revisar_sucursal(conn, sucursal)
    conn.close()
    assert sql("SELECT activo FROM lotes WHERE id = %s", (lote_id,))[0][0] == 1

    r = tasks.verificar_sucursal.apply(args=(sucursal,)).result
    assert r["bajas_automaticas"] == 1
    assert sql("SELECT activo, motivo_baja FROM lotes WHERE id = %s", (lote_id,))[0] == (0, "vencido_automatico")
    assert len(avisos(sql, sucursal, "lote_vencido")) == 1

    # Otra pasada no repite nada
    assert tasks.verificar_sucursal.apply(args=(sucursal,)).result["bajas_automaticas"] == 0
    assert len(avisos(sql, sucursal, "lote_vencido")) == 1


# --- Mails ---

class SMTPFalso:
    """Imita smtplib.SMTP: guarda lo que se manda. Con fallas=N, los primeros
    N envíos fallan como si el servidor de correo estuviera caído."""
    enviados, fallas = [], 0

    def __init__(self, *args, **kwargs):
        if SMTPFalso.fallas:
            SMTPFalso.fallas -= 1
            raise ConnectionRefusedError("SMTP caído (simulado)")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def send_message(self, msg):
        SMTPFalso.enviados.append(msg)


@pytest.fixture
def mail(sql):
    """Id de tarea para el mail; deja el SMTP falso limpio y borra el registro al final."""
    SMTPFalso.enviados, SMTPFalso.fallas = [], 0
    tarea_id = str(uuid.uuid4())
    with mock.patch.object(tasks.smtplib, "SMTP", SMTPFalso), \
         mock.patch.object(tasks.enviar_mail_alertas, "retry_backoff", False):
        yield tarea_id
    sql("DELETE FROM mails_enviados WHERE tarea_id = %s", (tarea_id,))


def mandar(tarea_id):
    return tasks.enviar_mail_alertas.apply(
        args=("encargado@prueba.test", NOMBRE, ["⚠ El lote X vence en 2 día(s)."]),
        task_id=tarea_id)


def test_mail_no_se_repite_si_la_tarea_vuelve(sql, mail):
    # Lo que pasa si el worker muere después de mandar y antes del ack:
    # Redis le da la misma tarea (mismo id) a otro worker
    assert mandar(mail).successful()
    assert mandar(mail).result["repetido"] is True
    assert len(SMTPFalso.enviados) == 1
    assert SMTPFalso.enviados[0]["Message-ID"] == f"<{mail}@freshnotify>"
    assert sql("SELECT COUNT(*) FROM mails_enviados WHERE tarea_id = %s", (mail,))[0][0] == 1


def test_si_falla_el_smtp_se_reintenta_y_sale_una_vez(mail):
    SMTPFalso.fallas = 2
    assert mandar(mail).successful()
    assert len(SMTPFalso.enviados) == 1


def test_si_no_se_puede_anotar_no_se_reintenta(mail):
    # El mail ya salió: reintentar la tarea lo mandaría otra vez
    falla = pymysql.err.OperationalError(2013, "Lost connection (simulado)")
    with mock.patch.object(tasks.repo, "registrar_mail_enviado", side_effect=falla):
        assert mandar(mail).successful()
    assert len(SMTPFalso.enviados) == 1
