"""
Sucursales: el login y lo que hace el administrador desde el monitor.

bcrypt no corre acá: el que llama pasa la función del pool de procesos
(verificar / hashear), así el servicio no sabe cómo se paraleliza.
"""

from src.infrastructure.repositories import supermercados as repo

UMBRAL_MINIMO, UMBRAL_MAXIMO = 1, 60  # días de anticipación para avisar
LARGO_MINIMO_PASSWORD = 4


def _error(mensaje: str) -> dict:
    return {"ok": False, "mensaje": mensaje}


async def autenticar(conn, nombre: str, password: str, verificar) -> tuple[dict | None, str]:
    """Devuelve ({"supermercado_id", "nombre"}, "") si puede entrar, o
    (None, motivo) si no. verificar(password, hash) es una corrutina."""
    nombre = (nombre or "").strip()
    if not nombre or not password:
        return None, "Nombre y contraseña son obligatorios."

    sm = await repo.buscar_por_nombre(conn, nombre)
    if sm is None:
        return None, f"El supermercado '{nombre}' no está registrado. Pedí el alta al administrador."
    if not sm["activo"]:
        return None, f"El supermercado '{nombre}' está desactivado."
    if sm["password_hash"] is None:
        return None, "La sucursal no tiene credencial asignada. Pedila al administrador."
    if not await verificar(password, sm["password_hash"]):
        return None, "Credenciales inválidas."
    return {"supermercado_id": sm["id"], "nombre": sm["nombre"]}, ""


async def resumen(conn, supermercado_id: int) -> dict:
    """Lo que se le muestra a la sucursal al conectarse y cuando lo pide."""
    fila = await repo.resumen(conn, supermercado_id)
    return {
        "tipo": "resumen_estado",
        "ok": True,
        "umbral_dias": fila["umbral_dias"],
        "total_lotes": int(fila["total_lotes"]),
        "por_vencer": int(fila["por_vencer"]),
        "vencidos": int(fila["vencidos"]),
        "notificaciones_no_leidas": int(fila["notificaciones_no_leidas"]),
    }


# --- Monitor ---

async def registrar(conn, nombre: str, password: str, umbral_dias, email: str | None, hashear) -> dict:
    """Alta de una sucursal. hashear(password) es una corrutina; se llama
    después de validar todo lo demás, porque es lo que más cuesta."""
    nombre = (nombre or "").strip()
    if not nombre:
        return _error("El nombre es obligatorio.")
    if len(password or "") < LARGO_MINIMO_PASSWORD:
        return _error(f"La contraseña debe tener al menos {LARGO_MINIMO_PASSWORD} caracteres.")
    try:
        umbral_dias = int(umbral_dias)
        if not UMBRAL_MINIMO <= umbral_dias <= UMBRAL_MAXIMO:
            raise ValueError
    except (ValueError, TypeError):
        return _error(f"El umbral debe ser un entero entre {UMBRAL_MINIMO} y {UMBRAL_MAXIMO} días.")
    email = (email or "").strip() or None
    if email is not None and "@" not in email:
        return _error("El mail no parece válido.")

    password_hash = await hashear(password)
    if not await repo.insertar(conn, nombre, password_hash, umbral_dias, email):
        return _error(f"Ya existe un supermercado llamado '{nombre}'.")
    return {"ok": True, "mensaje": f"Supermercado '{nombre}' registrado (umbral: {umbral_dias} días)."}


async def listar(conn) -> dict:
    return {
        "ok": True,
        "supermercados": [
            {
                "nombre": f["nombre"],
                "umbral_dias": f["umbral_dias"],
                "activo": bool(f["activo"]),
                "email": f["email"],
                "lotes_activos": int(f["lotes_activos"]),
            }
            for f in await repo.listar(conn)
        ],
    }


async def cambiar_activo(conn, nombre: str, activo: bool) -> dict:
    nombre = (nombre or "").strip()
    if await repo.cambiar_activo(conn, nombre, activo) == 0:
        return _error(f"No existe el supermercado '{nombre}' (o ya estaba así).")
    estado = "activado" if activo else "desactivado"
    return {"ok": True, "mensaje": f"Supermercado '{nombre}' {estado}."}


async def id_por_nombre(conn, nombre: str) -> int | None:
    sm = await repo.buscar_por_nombre(conn, (nombre or "").strip())
    return sm["id"] if sm else None


async def estadisticas(conn) -> dict:
    """Totales generales para el monitor."""
    return {"ok": True, "estadisticas": {k: int(v) for k, v in (await repo.estadisticas(conn)).items()}}
