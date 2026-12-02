"""Outbox contra MariaDB real: el cambio y su aviso se guardan juntos o no se
guarda ninguno. Que después el aviso salga lo prueban los tests del relay
(test_servidor_piezas.py)."""

import asyncio
import json
from unittest import mock

import pymysql.err
import pytest

from src.infrastructure import get_async_connection, get_sync_connection
from src.infrastructure.repositories import sync_workers
from src.servicios import lotes, vencimientos
from tests.conftest import borrar_sucursal

pytestmark = pytest.mark.integracion

NOMBRE = "Prueba Pytest Outbox"
EMAIL = "encargado@outbox.test"


@pytest.fixture
def sucursal(sql):
    borrar_sucursal(sql, NOMBRE)
    sql("INSERT INTO supermercados (nombre, umbral_dias, email) VALUES (%s, 7, %s)", (NOMBRE, EMAIL))
    yield sql("SELECT id FROM supermercados WHERE nombre = %s", (NOMBRE,))[0][0]
    borrar_sucursal(sql, NOMBRE)


def eventos(sql, sm):
    filas = sql("SELECT tarea, argumentos FROM outbox WHERE supermercado_id = %s ORDER BY id", (sm,))
    return [(tarea, json.loads(args)) for tarea, args in filas]


def con_conexion(corrutina):
    async def caso():
        conn = await get_async_connection()
        try:
            return await corrutina(conn)
        finally:
            conn.close()
    return asyncio.run(caso())


def test_el_alta_deja_su_aviso_en_el_outbox(sql, sucursal):
    r = con_conexion(lambda c: lotes.crear(c, sucursal, "OB-1", "Leche", "lacteos", 3, "2030-01-01"))
    assert r["ok"]
    assert eventos(sql, sucursal) == [
        ("notificar_evento", [sucursal, "lote_creado", "Alta: lote OB-1 (Leche) ingresó al inventario."]),
    ]
    # Si el alta no se hace (código repetido), tampoco hay aviso
    r = con_conexion(lambda c: lotes.crear(c, sucursal, "OB-1", "Leche", "lacteos", 3, "2030-01-01"))
    assert not r["ok"]
    assert len(eventos(sql, sucursal)) == 1


def test_si_no_se_puede_guardar_el_aviso_no_se_guarda_el_lote(sql, sucursal):
    # Antes el lote quedaba confirmado y el aviso se perdía si fallaba
    # el encolado. Ahora van en la misma transacción.
    corte = pymysql.err.OperationalError(2013, "Lost connection (simulado)")
    with mock.patch.object(lotes.outbox, "registrar_evento", side_effect=corte):
        with pytest.raises(pymysql.err.OperationalError):
            con_conexion(lambda c: lotes.crear(c, sucursal, "OB-2", "Queso", "lacteos", 1, "2030-01-01"))
    assert sql("SELECT COUNT(*) FROM lotes WHERE supermercado_id = %s", (sucursal,))[0][0] == 0
    assert eventos(sql, sucursal) == []


def agregar_lote(sql, sm, codigo, dias):
    sql("INSERT INTO lotes (supermercado_id, codigo, producto, cantidad, fecha_vencimiento) "
        "VALUES (%s, %s, 'Yogur', 4, CURDATE() + INTERVAL %s DAY)", (sm, codigo, dias))


def revisar(sm):
    conn = get_sync_connection()
    try:
        return vencimientos.revisar_sucursal(conn, sm)
    finally:
        conn.close()


def test_la_revision_deja_el_mail_en_el_outbox(sql, sucursal):
    agregar_lote(sql, sucursal, "PRONTO", 2)
    agregar_lote(sql, sucursal, "VIEJO", -1)
    _, nuevos = revisar(sucursal)
    assert [tipo for tipo, _ in nuevos] == ["vencimiento_proximo", "lote_vencido"]
    assert eventos(sql, sucursal) == [
        ("enviar_mail_alertas", [EMAIL, NOMBRE, [m for _, m in nuevos]]),
    ]
    # Otra pasada no tiene avisos nuevos, así que tampoco mail
    assert revisar(sucursal)[1] == []
    assert len(eventos(sql, sucursal)) == 1


def test_si_no_se_puede_guardar_el_mail_la_revision_se_deshace(sql, sucursal):
    # Sin la transacción, el reintento vería los avisos ya guardados y no
    # mandaría el mail
    agregar_lote(sql, sucursal, "PRONTO", 2)
    agregar_lote(sql, sucursal, "VIEJO", -1)
    corte = pymysql.err.OperationalError(2013, "Lost connection (simulado)")
    with mock.patch.object(sync_workers, "registrar_evento", side_effect=corte):
        with pytest.raises(pymysql.err.OperationalError):
            revisar(sucursal)
    assert sql("SELECT COUNT(*) FROM notificaciones WHERE supermercado_id = %s", (sucursal,))[0][0] == 0
    assert sql("SELECT COUNT(*) FROM lotes WHERE supermercado_id = %s AND activo", (sucursal,))[0][0] == 2

    _, nuevos = revisar(sucursal)
    assert len(nuevos) == 2
    assert [tarea for tarea, _ in eventos(sql, sucursal)] == ["enviar_mail_alertas"]
