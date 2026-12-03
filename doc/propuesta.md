# FreshNotify — Propuesta conceptual

Sistema distribuido para controlar los vencimientos de los lotes de alimentos de una cadena de
supermercados. Este documento describe qué hace el sistema, cómo está armado y qué hace cada
entidad. Refleja la implementación actual; el detalle de las decisiones y las mediciones está
en el [README](../README.md).

## 1. Problema

Cada sucursal maneja muchos lotes perecederos, cada uno con su fecha de vencimiento. Revisarlos
a mano lleva tiempo y es fácil que se escape alguno, y un lote vencido en góndola es mercadería
perdida y un riesgo para el cliente.

## 2. Qué hace el sistema

- Cada sucursal se conecta al servidor central con su usuario y carga, modifica, consulta y da
  de baja sus lotes.
- El sistema revisa los vencimientos solo, cada 30 segundos:
  - un lote que vence dentro del umbral de la sucursal (de 1 a 60 días, lo elige cada una)
    genera una alerta, una vez por día;
  - un lote ya vencido se da de baja automáticamente y genera una alerta.
- Las alertas y los avisos de cada operación llegan **en el momento** a la sucursal si está
  conectada, y quedan en su **historial** si no lo está.
- Si hubo alertas nuevas y la sucursal tiene un mail cargado, el encargado recibe **un mail**
  con el resumen.
- Un **administrador** da de alta las sucursales, las activa o desactiva, consulta
  estadísticas y puede forzar las tareas periódicas.

Fuera de alcance: interfaz web, stock y ventas, más de un administrador.

## 3. Arquitectura

```mermaid
flowchart LR
    subgraph Sucursales
        A[Sucursal A<br/>cliente CLI]
        B[Sucursal B<br/>cliente CLI]
        N[… N sucursales]
    end
    M[Monitor<br/>administrador]

    subgraph S[Servidor central · AsyncIO, un event loop]
        CL[Atención de sucursales<br/>login + pedidos]
        AD[Comandos del monitor]
        SV[[Servicios<br/>reglas del negocio]]
        RL[Relay del outbox]
        NO[Suscriptor pub/sub]
        CT[Thread que encola]
    end
    P[Pool de autenticación<br/>procesos · bcrypt]

    DB[(MariaDB<br/>datos + outbox)]

    subgraph R[Redis]
        QN[[cola notificaciones]]
        QM[[cola mails]]
        PS{{canal pub/sub}}
    end

    WN[worker-notif<br/>avisos y vencimientos]
    WM[worker-mail ×N]
    BT[beat<br/>cada 30 s · 3 AM]
    SMTP[Servidor de correo]

    A & B & N -- "TCP :8888" --> CL
    M -- socket Unix --> AD
    CL -- verificar contraseña --> P
    CL & AD --> SV
    SV -- "cambio + evento<br/>en una transacción" --> DB
    RL -- lee pendientes --> DB
    RL --> CT
    AD -- forzar tarea --> CT
    CT --> QN & QM
    BT --> QN
    QN --> WN
    WN -- "alertas, bajas<br/>y mail al outbox" --> DB
    WN -- publica --> PS
    PS --> NO
    NO -- 🔔 en vivo --> CL
    QM --> WM
    WM --> SMTP
```

Todo corre en Docker Compose. El servidor es un único proceso con un event loop; el trabajo que
no necesita una respuesta inmediata (avisos, revisión de vencimientos, mails, limpieza) lo hacen
workers de Celery, que se escalan de forma independiente por cola.

### Capas del código

| Capa | Dónde | Qué hace |
|---|---|---|
| Presentación | `src/client`, `src/monitor` | menús de la sucursal y del administrador |
| Transporte | `src/server`, `src/shared/protocol.py` | sockets, sesiones, protocolo, esquemas, errores |
| Servicios | `src/servicios` | reglas del negocio: validaciones, mensajes, qué se avisa y qué va en una transacción |
| Infraestructura | `src/infrastructure` | conexiones y repositorios (solo SQL) |
| Tareas | `src/workers` | tareas de Celery; delegan las reglas en los servicios |

## 4. Actores

| Actor | Cómo se conecta | Qué puede hacer |
|---|---|---|
| **Sucursal** (encargado) | cliente CLI por TCP, con nombre y contraseña | operar sobre **sus** lotes, ver su historial y su resumen |
| **Administrador** | monitor por socket Unix, en la misma máquina que el servidor | gestionar sucursales, ver estadísticas y estado, forzar tareas |
| **Beat** | encola en Redis | disparar la revisión de vencimientos (cada 30 s) y la limpieza (3 AM) |
| **Workers** | consumen de Redis | generar avisos, revisar vencimientos, mandar mails |

La sucursal solo ve sus propios datos: cada consulta usa el id de la sesión autenticada, nunca
uno que mande el cliente. El rol de administrador lo da el canal: las acciones del monitor no
existen por TCP.

## 5. Entidades y funcionalidades

```mermaid
erDiagram
    SUPERMERCADO ||--o{ LOTE : tiene
    SUPERMERCADO ||--o{ NOTIFICACION : recibe
    SUPERMERCADO ||--o{ OUTBOX : genera
    OUTBOX ||--o| MAIL_ENVIADO : "si es un mail"

    SUPERMERCADO {
        int id PK
        string nombre UK
        string password_hash
        int umbral_dias
        string email
        bool activo
    }
    LOTE {
        int id PK
        int supermercado_id FK
        string codigo "UNIQUE por sucursal"
        string producto
        string categoria
        int cantidad
        date fecha_vencimiento
        bool activo
        enum motivo_baja
    }
    NOTIFICACION {
        int id PK
        int supermercado_id FK
        string tipo
        text mensaje
        bool leida
        string clave "UNIQUE por sucursal"
    }
    OUTBOX {
        bigint id PK
        int supermercado_id FK
        string tarea
        json argumentos
        datetime enviado_en "NULL = pendiente"
    }
    MAIL_ENVIADO {
        string tarea_id PK
        string destinatario
    }
```

### Supermercado (sucursal)

Cada sucursal de la cadena. Tiene credencial propia (hash bcrypt), un umbral de días para las
alertas y, opcionalmente, el mail del encargado.

| Funcionalidad | Quién | Reglas |
|---|---|---|
| Iniciar sesión | sucursal | contraseña verificada en un pool de procesos; debe estar activa; **una sola sesión por sucursal** |
| Ver resumen | sucursal | lotes activos, por vencer, vencidos y notificaciones sin leer; se muestra también al entrar |
| Registrar | administrador | nombre único, contraseña de 4+ caracteres, umbral entre 1 y 60 días, mail opcional |
| Listar | administrador | con su cantidad de lotes activos |
| Activar / desactivar | administrador | al desactivarla, si está conectada se le avisa y se corta la sesión; sus revisiones se saltean |
| Estadísticas y estado | administrador | totales generales, sesiones conectadas, contadores del pool de autenticación |

### Lote

Un lote de un producto con su fecha de vencimiento. Las bajas son lógicas (`activo = FALSE` con
un motivo): el código de un lote dado de baja no se reutiliza.

| Funcionalidad | Quién | Reglas |
|---|---|---|
| Alta | sucursal | código y producto obligatorios, código único en la sucursal, cantidad > 0, fecha `YYYY-MM-DD`, categoría de una lista fija |
| Listar | sucursal | activos, primero los que vencen antes, con los días restantes |
| Buscar | sucursal | por código, entre los activos |
| Modificar | sucursal | solo los campos enviados, con las mismas validaciones del alta |
| Baja manual | sucursal | motivo `eliminado_manual` |
| Baja automática | worker | lote activo con fecha pasada; motivo `vencido_automatico` |

Alta, modificación y baja manual generan un aviso, que se guarda en el outbox **en la misma
transacción** que el cambio.

### Notificación

Historial de avisos de cada sucursal: operaciones sobre lotes, lotes por vencer y lotes vencidos.

| Funcionalidad | Quién | Reglas |
|---|---|---|
| Generar | worker | primero se guarda y después se publica; la `clave` única evita duplicados (por id de tarea en los avisos, por lote y día en las alertas) |
| Recibir en vivo | sucursal | si está conectada, el servidor se la reenvía apenas el worker la publica |
| Ver historial | sucursal | las últimas 50, todas o solo las no leídas; las que se muestran quedan leídas |
| Limpiar | worker (3 AM) | se borran las leídas de más de 30 días |

### Evento del outbox

Una tarea de Celery pendiente de encolar: un aviso de lote (`notificar_evento`) o el mail de una
revisión (`enviar_mail_alertas`). Existe para que un cambio confirmado en MariaDB no pierda su
aviso si Redis no está disponible.

| Funcionalidad | Quién | Reglas |
|---|---|---|
| Registrar | servicios (servidor y worker) | en la misma transacción que el cambio que lo origina |
| Encolar | relay del servidor | en orden; se despierta después de cada cambio y revisa cada 5 s; si Redis no responde, se detiene y reintenta |
| Marcar enviado | relay del servidor | después de encolar; la tarea lleva el id `outbox-<id>`, así una tarea encolada dos veces no duplica el aviso ni el mail |
| Limpiar | worker (3 AM) | se borran los enviados de más de 30 días |

### Mail enviado

Registro de los mails que ya salieron, por id de tarea. Antes de mandar se consulta: si una tarea
vuelve (reintento, reentrega de Redis o un evento encolado dos veces), el mail no se repite.

## 6. Flujos principales

### Alta de un lote

```mermaid
sequenceDiagram
    actor S as Sucursal
    participant SV as Servidor
    participant DB as MariaDB
    participant R as Redis
    participant W as worker-notif

    S->>SV: crear_lote
    SV->>DB: INSERT lote + INSERT outbox (una transacción)
    SV-->>S: "Lote dado de alta"
    Note over SV: el relay se despierta
    SV->>DB: eventos pendientes
    SV->>R: notificar_evento (id outbox-N)
    SV->>DB: marcar enviado
    R->>W: tarea
    W->>DB: INSERT notificación (clave evento:outbox-N)
    W->>R: publish
    R->>SV: mensaje pub/sub
    SV-->>S: 🔔 notificación
```

Si Redis está caído, la sucursal recibe su respuesta igual y el evento queda pendiente en el
outbox hasta que Redis vuelve.

### Revisión de vencimientos

```mermaid
sequenceDiagram
    participant B as beat
    participant R as Redis
    participant W as worker-notif
    participant DB as MariaDB
    participant SV as Servidor (relay)
    participant WM as worker-mail

    B->>R: verificar_vencimientos (cada 30 s)
    R->>W: verificar_vencimientos
    W->>R: una verificar_sucursal por sucursal activa
    R->>W: verificar_sucursal
    W->>DB: alertas + bajas + mail al outbox (una transacción)
    W->>R: publish de cada alerta (🔔 en vivo)
    SV->>DB: eventos pendientes
    SV->>R: enviar_mail_alertas (cola mails)
    R->>WM: tarea
    WM->>WM: SMTP, y se anota en mails_enviados
```

## 7. Cómo cubre el programa de la materia

| Unidad | Dónde aparece |
|---|---|
| Programación concurrente | sesiones compartidas en un solo event loop; `BoundedSemaphore` y `Value` con lock en el pool de autenticación; `UNIQUE` y transacciones para que workers concurrentes no dupliquen avisos |
| Sockets | servidor TCP dual stack (IPv4 e IPv6) para las sucursales y socket Unix para el administrador, con protocolo propio (largo + JSON) |
| Programación paralela | bcrypt en un `ProcessPoolExecutor`; workers de Celery en varios procesos y contenedores |
| Programación asincrónica | servidor AsyncIO; colas de tareas distribuidas con Celery y Redis; pub/sub; relay del outbox |
| Orquestación | Docker Compose con servicios, volúmenes, healthchecks, puertos limitados a `127.0.0.1` y escalado por cola |
