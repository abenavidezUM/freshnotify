"""
Consultas de los workers de Celery: vencimientos, bajas automáticas,
notificaciones y limpieza. Son sincrónicas (PyMySQL) porque los workers
no tienen event loop. Las reglas de la revisión (qué se avisa, qué va en
una misma transacción) están en src/servicios/vencimientos.py.
"""

import json

import pymysql.cursors
import pymysql.err


def ids_supermercados_activos(conn) -> list[int]:
    with conn.cursor() as cur:
        cur.execute("SELECT id FROM supermercados WHERE activo = TRUE ORDER BY id")
        return [fila[0] for fila in cur.fetchall()]


def supermercado_activo(conn, supermercado_id: int) -> dict | None:
    """None si no existe o si la desactivaron mientras la tarea esperaba en la cola."""
    with conn.cursor(pymysql.cursors.DictCursor) as cur:
        cur.execute(
            "SELECT id, nombre, umbral_dias, email FROM supermercados WHERE id = %s AND activo = TRUE",
            (supermercado_id,),
        )
        return cur.fetchone()


def lotes_por_vencer(conn, supermercado_id: int, umbral_dias: int) -> list[dict]:
    """Lotes activos que vencen dentro del umbral de la sucursal (incluye hoy)."""
    with conn.cursor(pymysql.cursors.DictCursor) as cur:
        cur.execute(
            """
            SELECT codigo, producto, cantidad, fecha_vencimiento,
                   DATEDIFF(fecha_vencimiento, CURDATE()) AS dias_restantes
            FROM lotes
            WHERE supermercado_id = %s AND activo = TRUE
              AND fecha_vencimiento >= CURDATE()
              AND fecha_vencimiento <= DATE_ADD(CURDATE(), INTERVAL %s DAY)
            ORDER BY fecha_vencimiento, id
            """,
            (supermercado_id, umbral_dias),
        )
        return list(cur.fetchall())


def lotes_vencidos(conn, supermercado_id: int) -> list[dict]:
    """Lotes activos que ya pasaron su fecha de vencimiento."""
    with conn.cursor(pymysql.cursors.DictCursor) as cur:
        cur.execute(
            """
            SELECT id, codigo, producto, cantidad FROM lotes
            WHERE supermercado_id = %s AND activo = TRUE AND fecha_vencimiento < CURDATE()
            ORDER BY id
            """,
            (supermercado_id,),
        )
        return list(cur.fetchall())


def dar_baja_vencido(conn, lote_id: int) -> bool:
    """False si el lote ya no estaba activo.

    El "AND activo = TRUE" es para cuando dos workers revisan la misma
    sucursal a la vez: los dos ven el lote en el SELECT, pero solo a uno le
    cambia la fila (rowcount 1) y el otro no avisa dos veces. Lo mismo si la
    sucursal lo eliminó justo antes.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE lotes SET activo = FALSE, motivo_baja = 'vencido_automatico'
            WHERE id = %s AND activo = TRUE
            """,
            (lote_id,),
        )
        return cur.rowcount == 1


def crear_notificacion(conn, supermercado_id: int, tipo: str, mensaje: str,
                       clave: str | None = None, diaria: bool = False) -> bool:
    """Guarda la notificación. Devuelve False si ya había una con esa clave.

    La clave evita avisos repetidos y el UNIQUE (supermercado_id, clave) de la
    tabla es el que decide. Antes se preguntaba primero "¿ya avisé?" y después
    se insertaba, y con dos workers a la vez los dos podían preguntar antes de
    que el otro insertara. Así no hay hueco entre leer y escribir.

    Con diaria=True se le agrega la fecha a la clave: las alertas de "vence
    pronto" van una vez por día, no una sola vez.
    """
    valor_clave = "CONCAT(%s, ':', CURDATE())" if diaria else "%s"
    with conn.cursor() as cur:
        try:
            cur.execute(
                f"""
                INSERT INTO notificaciones (supermercado_id, tipo, mensaje, clave)
                VALUES (%s, %s, %s, {valor_clave})
                """,
                (supermercado_id, tipo, mensaje, clave),
            )
        except pymysql.err.IntegrityError as e:
            if e.args[0] == 1062:  # clave duplicada
                return False
            raise
    return True


def limpiar_notificaciones_antiguas(conn, dias_retencion: int) -> int:
    """Borra las notificaciones leídas más viejas que la retención. Devuelve cuántas."""
    with conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM notificaciones
            WHERE leida = TRUE AND creado_en < DATE_SUB(NOW(), INTERVAL %s DAY)
            """,
            (dias_retencion,),
        )
        return cur.rowcount


def mail_ya_enviado(conn, tarea_id: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM mails_enviados WHERE tarea_id = %s", (tarea_id,))
        return cur.fetchone() is not None


def registrar_mail_enviado(conn, tarea_id: str, destinatario: str) -> None:
    # IGNORE: si dos entregas de la misma tarea llegaran a mandarlo, la
    # segunda no tiene por qué fallar al anotarlo
    with conn.cursor() as cur:
        cur.execute(
            "INSERT IGNORE INTO mails_enviados (tarea_id, destinatario) VALUES (%s, %s)",
            (tarea_id, destinatario),
        )


def registrar_evento(conn, supermercado_id: int, tarea: str, argumentos: list) -> None:
    """Igual que en repositories/outbox.py, para los workers."""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO outbox (supermercado_id, tarea, argumentos) VALUES (%s, %s, %s)",
            (supermercado_id, tarea, json.dumps(argumentos, ensure_ascii=False)),
        )


def limpiar_outbox(conn, dias_retencion: int) -> int:
    """Borra los eventos que ya se encolaron hace rato. Los pendientes no."""
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM outbox WHERE enviado_en < DATE_SUB(NOW(), INTERVAL %s DAY)",
            (dias_retencion,),
        )
        return cur.rowcount


def limpiar_mails_enviados(conn, dias_retencion: int) -> int:
    """Una tarea no vuelve después de unos minutos, así que el registro viejo ya no sirve."""
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM mails_enviados WHERE enviado_en < DATE_SUB(NOW(), INTERVAL %s DAY)",
            (dias_retencion,),
        )
        return cur.rowcount
