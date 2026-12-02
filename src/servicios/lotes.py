"""
Lo que hace una sucursal con sus lotes: alta, consulta, modificación y baja.

Cada función recibe el supermercado_id de la sesión y devuelve un dict
{"ok": ..., ...} listo para mandar al cliente. Las que cambian un lote
dejan además el aviso en el outbox.
"""

from datetime import date, datetime

from src.infrastructure import transaccion
from src.infrastructure.repositories import lotes as repo, outbox

CATEGORIAS_VALIDAS = {"lacteos", "carnes", "frescos", "frutas_verduras", "almacen", "congelados", "general"}


class DatoInvalido(ValueError):
    """Un dato del lote no cumple las reglas. El mensaje es para la sucursal."""


def _categoria(valor: str) -> str:
    categoria = valor.strip().lower()
    if categoria not in CATEGORIAS_VALIDAS:
        raise DatoInvalido(f"Categoría inválida. Opciones: {', '.join(sorted(CATEGORIAS_VALIDAS))}.")
    return categoria


def _cantidad(valor) -> int:
    try:
        cantidad = int(valor)
    except (ValueError, TypeError):
        raise DatoInvalido("La cantidad debe ser un número entero.") from None
    if cantidad <= 0:
        raise DatoInvalido("La cantidad debe ser mayor a cero.")
    return cantidad


def _fecha(valor: str) -> date:
    try:
        return datetime.strptime(valor, "%Y-%m-%d").date()
    except (ValueError, TypeError):
        raise DatoInvalido("Fecha inválida. Formato esperado: YYYY-MM-DD.") from None


def _error(mensaje: str) -> dict:
    return {"ok": False, "mensaje": mensaje}


def _no_existe(codigo: str) -> dict:
    return _error(f"No hay ningún lote activo con código '{codigo}'.")


async def _avisar(conn, supermercado_id: int, tipo: str, mensaje: str) -> None:
    """El aviso del cambio queda en el outbox, en la misma transacción que el
    cambio: o se guardan los dos o ninguno. Lo encola después el relay del
    servidor, así que si Redis está caído el aviso no se pierde, espera."""
    await outbox.registrar_evento(conn, supermercado_id, "notificar_evento",
                                  [supermercado_id, tipo, mensaje])


def _serializar(fila: dict) -> dict:
    """Fila de la BD → dict para mandar como JSON (la fecha va como texto)."""
    return {
        "codigo": fila["codigo"],
        "producto": fila["producto"],
        "categoria": fila["categoria"],
        "cantidad": fila["cantidad"],
        "fecha_vencimiento": fila["fecha_vencimiento"].isoformat(),
        "dias_restantes": int(fila["dias_restantes"]),
    }


async def crear(conn, supermercado_id: int, codigo: str, producto: str,
                categoria: str | None, cantidad, fecha_vencimiento: str) -> dict:
    codigo = (codigo or "").strip()
    producto = (producto or "").strip()
    if not codigo or not producto:
        return _error("El código y el producto son obligatorios.")
    try:
        categoria = _categoria(categoria or "general")
        cantidad = _cantidad(cantidad)
        fecha = _fecha(fecha_vencimiento)
    except DatoInvalido as e:
        return _error(str(e))

    async with transaccion(conn):
        if not await repo.insertar_lote(conn, supermercado_id, codigo, producto, categoria, cantidad, fecha):
            return _error(f"Ya existe un lote activo o histórico con el código '{codigo}'.")
        await _avisar(conn, supermercado_id, "lote_creado",
                      f"Alta: lote {codigo} ({producto}) ingresó al inventario.")
    return {"ok": True, "mensaje": f"Lote '{codigo}' ({producto}) dado de alta."}


async def listar(conn, supermercado_id: int) -> dict:
    """Lotes activos, primero los que vencen antes."""
    return {"ok": True, "lotes": [_serializar(f) for f in await repo.lotes_activos(conn, supermercado_id)]}


async def buscar(conn, supermercado_id: int, codigo: str) -> dict:
    codigo = (codigo or "").strip()
    fila = await repo.lote_activo(conn, supermercado_id, codigo)
    if fila is None:
        return _no_existe(codigo)
    return {"ok": True, "lote": _serializar(fila)}


async def actualizar(conn, supermercado_id: int, codigo: str, producto=None,
                     categoria=None, cantidad=None, fecha_vencimiento=None) -> dict:
    """Cambia solo los campos que vienen (los None o vacíos se ignoran)."""
    cambios = {}
    try:
        if producto is not None and producto.strip():
            cambios["producto"] = producto.strip()
        if categoria is not None and categoria.strip():
            cambios["categoria"] = _categoria(categoria)
        if cantidad is not None:
            cambios["cantidad"] = _cantidad(cantidad)
        if fecha_vencimiento is not None:
            cambios["fecha_vencimiento"] = _fecha(fecha_vencimiento)
    except DatoInvalido as e:
        return _error(str(e))
    if not cambios:
        return _error("No se indicó ningún campo para modificar.")

    codigo = (codigo or "").strip()
    async with transaccion(conn):
        if await repo.actualizar_lote(conn, supermercado_id, codigo, cambios) == 0:
            return _no_existe(codigo)
        await _avisar(conn, supermercado_id, "lote_actualizado", f"Modificación: lote {codigo} actualizado.")
    return {"ok": True, "mensaje": f"Lote '{codigo}' actualizado."}


async def eliminar(conn, supermercado_id: int, codigo: str) -> dict:
    """Baja manual: el lote queda en la tabla con motivo 'eliminado_manual'."""
    codigo = (codigo or "").strip()
    async with transaccion(conn):
        if await repo.dar_baja_manual(conn, supermercado_id, codigo) == 0:
            return _no_existe(codigo)
        await _avisar(conn, supermercado_id, "lote_eliminado",
                      f"Baja manual: lote {codigo} salió del inventario.")
    return {"ok": True, "mensaje": f"Lote '{codigo}' eliminado del inventario."}
