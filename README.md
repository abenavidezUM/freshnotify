# FreshNotify

Sistema distribuido de gestión de vencimientos de **lotes de alimentos para supermercados**.
Proyecto final de **Computación II (2038)** — Ingeniería en Informática, Universidad de Mendoza.

## El problema

Un supermercado maneja muchos lotes de productos perecederos, cada uno con su fecha de
vencimiento. Controlarlos a mano lleva tiempo y es fácil que se escape alguno, y un lote vencido
en góndola es plata perdida y un riesgo para el cliente.

La idea de FreshNotify es que cada sucursal cargue sus lotes y que el sistema revise los
vencimientos solo, avisando en el momento cuando un lote está por vencer (cada sucursal elige
con cuántos días de anticipación).

La propuesta conceptual (actores, entidades y sus funcionalidades, modelo de datos y flujos
principales) está en [`doc/propuesta.md`](doc/propuesta.md).

## Arquitectura

- **Servidor central** (AsyncIO): acepta múltiples supermercados concurrentes por TCP, despacha
  operaciones CRUD y reenvía notificaciones en tiempo real.
- **Cliente CLI** (uno por sucursal): gestiona el inventario de lotes por TCP.
- **Monitor administrativo**: registra supermercados (con credencial) y consulta estadísticas
  vía Unix Domain Socket.
- **Workers de Celery** sobre **Redis**, en contenedores y con dos colas: `notificaciones`
  (avisos en vivo y revisión de vencimientos) y `mails` (resumen al encargado de cada sucursal).
  **Beat** lanza la revisión cada 30 s y la limpieza diaria.
- **Pool de autenticación** (`ProcessPoolExecutor`): verifica hashes bcrypt (CPU-bound) en
  procesos aparte, con semáforo de admisión y contadores en memoria compartida.
- **Servicios** (`src/servicios`): las reglas del negocio (validaciones, qué se avisa, qué va en
  una transacción). Los usan el servidor y los workers; los repositorios solo tienen SQL.
- **Outbox transaccional**: cada cambio guarda su aviso en la tabla `outbox` en la misma
  transacción, y un relay del servidor lo pasa a Celery. Si Redis está caído, el aviso espera.
- **MariaDB**: persistencia relacional (supermercados → lotes → notificaciones, y el outbox).
- **SMTP**: en desarrollo, Mailpit (no envía nada afuera) detrás de Toxiproxy, que le agrega la
  latencia de un proveedor real.

### Antes: un worker para todo

Así era en la etapa 2. Un solo worker hacía todo: la revisión de vencimientos de todas las
sucursales en una tarea y los avisos de cada operación.

```mermaid
flowchart LR
    subgraph Sucursales
        A[Supermercado A<br/>cliente CLI]
        B[Supermercado B<br/>cliente CLI]
        N[… N sucursales]
    end
    M[Monitor<br/>CLI local]

    subgraph S[Servidor central · AsyncIO, un event loop]
        TCP[conexiones TCP + sesiones]
        IPC[IPC del monitor · UDS]
        SUB[suscriptor Redis pub/sub]
    end
    P[Pool de autenticación<br/>ProcessPoolExecutor · bcrypt]

    R[(Redis<br/>broker + pub/sub)]
    W[Celery worker<br/>verificar_vencimientos<br/>notificar_evento]
    BT[Celery beat]
    DB[(MariaDB)]

    A & B & N -- TCP --> TCP
    M -- UDS --> IPC
    TCP -- run_in_executor --> P
    TCP -- .delay --> R
    TCP -- CRUD lotes --> DB
    BT --> R
    R -- consume tareas --> W
    W -- lee lotes · guarda notif. --> DB
    W -- publica notif. --> R
    R -- pub/sub --> SUB
```

### Ahora: workers por cola, en contenedores

Todo corre en Docker Compose: el servidor, los workers, beat, MariaDB, Redis y el mail. El
monitor y la sucursal también son contenedores, pero interactivos (se abren con `run`). El monitor
llega al socket Unix del servidor a través de un volumen compartido.

```mermaid
flowchart LR
    subgraph Sucursales[Sucursales · contenedor o cualquier máquina]
        A[Supermercado A<br/>cliente CLI]
        B[Supermercado B<br/>cliente CLI]
        N[… N sucursales]
    end

    subgraph Compose[Docker Compose]
        M[monitor<br/>contenedor interactivo]

        subgraph S[server · AsyncIO, un event loop]
            CL[clientes.py<br/>login + CRUD]
            SE[sesiones.py]
            AD[comandos_admin.py<br/>UDS]
            SV[[servicios<br/>reglas del negocio]]
            OB[outbox.py<br/>relay]
            NO[notificaciones.py<br/>pub/sub con reconexión]
            CT[tareas.py<br/>encola sin frenar el loop]
        end
        P[Pool de autenticación<br/>ProcessPoolExecutor · bcrypt]

        subgraph R[Redis]
            QN[[cola notificaciones]]
            QM[[cola mails]]
            PS{{canal pub/sub}}
        end

        subgraph W[workers y mail]
            WN[worker-notif<br/>verificar_sucursal<br/>notificar_evento]
            WM1[worker-mail 1]
            WM2[worker-mail …N]
            BT[beat]
            TP[Toxiproxy<br/>+150 ms por respuesta]
            MP[Mailpit<br/>SMTP de desarrollo]
        end
        DB[(MariaDB<br/>datos + outbox)]
    end

    A & B & N -- "TCP :8888" --> CL
    M -- UDS por volumen compartido --> AD
    CL --> SE
    NO --> SE
    CL -- run_in_executor --> P
    CL & AD --> SV
    SV -- "cambio + aviso<br/>en una transacción" --> DB
    CL -- despierta --> OB
    OB -- pendientes --> DB
    OB --> CT
    AD -- forzar tarea --> CT
    CT --> QN & QM
    BT --> QN
    QN --> WN
    WN -- "notif. · bajas · mail al outbox" --> DB
    WN -- publica --> PS
    PS --> NO
    QM --> WM1 & WM2
    WM1 & WM2 -- SMTP --> TP --> MP
```

### Qué cambió y por qué

- **Dos colas.** Los avisos son cortos y la sucursal los espera en el momento; los mails
  dependen de un servidor externo y tardan ~1 s cada uno. En una sola cola un aviso queda
  atrás de todos los mails pendientes (27 s contra 0,03 s, ver Resultados).
- **Workers en contenedores, escalables por cola.** Los mails pasan casi todo el tiempo
  esperando la red, así que con más procesos esperando a la vez salen más por segundo:
  `docker compose up -d --scale worker-mail=4`. Todos comparten el mismo Redis y nunca se
  hablan entre sí.
- **Revisión de a una sucursal por tarea.** `verificar_vencimientos` ya no revisa todo: encola
  una `verificar_sucursal` por sucursal y así se reparten entre los workers.
- **Tareas que se pueden repetir.** Con varios workers dos pueden revisar la misma sucursal a
  la vez, y con `acks_late` una tarea de un worker que se cae la vuelve a hacer otro. Para que
  eso no duplique avisos: un `UNIQUE (supermercado_id, clave)` en notificaciones, bajas con
  `UPDATE … AND activo = TRUE` y la baja y su aviso en una misma transacción. Los mails son la
  excepción: mandar y confirmar la tarea no son atómicos, así que la entrega es *al menos una
  vez*, con un registro de mails enviados y un Message-ID fijo para achicar el caso del
  duplicado (ver [Decisiones de diseño](#decisiones-de-diseño)).
- **Reintentos** ante MariaDB o Redis caídos (backoff exponencial con jitter, distinto según
  la tarea) y ante el SMTP caído en los mails.
- **El servidor se separó en módulos** (antes `server.py` hacía todo): sesiones, atención de
  clientes, notificaciones, comandos del monitor, cola de tareas y relay del outbox.
  `server.py` solo arma las piezas y maneja el arranque y el apagado.
- **Capa de servicios.** Los repositorios validaban datos y armaban los mensajes para el
  usuario. Ahora tienen solo SQL, y las reglas están en `src/servicios`, que usan tanto el
  servidor como los workers (ver [Decisiones de diseño](#decisiones-de-diseño)).
- **Outbox transaccional.** Antes el lote se confirmaba en MariaDB y recién después se encolaba
  el aviso en Redis: con Redis caído, el aviso se perdía. Ahora el aviso se guarda con el cambio
  y sale cuando Redis está (ver [Decisiones de diseño](#decisiones-de-diseño)).
- **Más robusto:** protocolo con tiempo máximo y esquema por acción, errores con código
  (`protocolo`, `base_datos`, `autenticacion`, `interno`), reconexión a Redis, apagado ordenado
  con SIGINT/SIGTERM y encolado que no frena el event loop si Redis no contesta. El thread que
  encola usa timeouts propios, así el apagado puede esperarlo y no queda colgado (ver
  [Decisiones de diseño](#decisiones-de-diseño)).

### Resultados

Medidos con 50 sucursales simuladas (3 lotes por vencer cada una: 150 avisos y 50 mails por
revisión), 150 ms de latencia por respuesta del SMTP (~1,1 s por mail) y 2 procesos por
contenedor.

| Prueba | Resultado |
|---|---|
| Aviso detrás de 50 mails, **una sola cola** | la 🔔 tarda **27,0 s** |
| Aviso detrás de 50 mails, **colas separadas** | la 🔔 tarda **0,03 s** |
| Revisión completa, 1 worker-mail | avisos en 0,58 s · mails en **27,4 s** |
| Revisión completa, 2 worker-mail | avisos en 0,47 s · mails en **14,1 s** |
| Revisión completa, 4 worker-mail | avisos en 0,73 s · mails en **7,9 s** |
| Ráfaga de 50 mails, 4 worker-mail | 7,7 s, repartidos 13 / 12 / 12 / 13 |
| Se mata un worker-mail a mitad de la ráfaga | llegan los 50, ninguno repetido (los 2 que tenía se reenvían a los ~90 s) |
| SMTP cortado 12 s / 60 s | llegan 10 de 10 en los dos casos |
| MariaDB apagada mientras el worker procesa un aviso | reintenta (2, 4, 7 s…) y lo guarda una vez cuando vuelve |
| Redis apagado con el servidor andando | las sucursales siguen recibiendo respuesta (3 ms) y la 🔔 vuelve sola cuando vuelve Redis |
| Alta de un lote con Redis que no contesta | la sucursal recibe la respuesta enseguida; el aviso queda en el outbox y llega una vez cuando Redis vuelve |
| SIGTERM al servidor con Redis que no contesta y un aviso pendiente | termina en 6 s (antes seguía vivo más de 60 s); el aviso queda en el outbox y sale al volver a arrancar, sin duplicarse |

## Protocolo

Cada mensaje es un JSON precedido por 4 bytes con su largo (big-endian), hasta 10 MB.

- Una vez que llega el primer byte, el resto tiene que llegar en 10 s; si no, se cierra la
  conexión (un cliente colgado no ocupa una sesión para siempre).
- Cada acción tiene su esquema (`src/shared/esquemas.py`): campos, tipos y cuáles son
  obligatorios. Un mensaje que no cumple se contesta con error y la sesión sigue; un largo
  imposible o un mensaje cortado deja el stream desincronizado y ahí sí se cierra.
- Los errores llevan un código para que el cliente sepa qué pasó sin leer el texto:

```json
{"tipo": "respuesta", "ok": false, "error": "base_datos",
 "mensaje": "No se pudo acceder a la base de datos. Probá de nuevo en un momento."}
```

| Código | Cuándo | ¿Sigue la sesión? |
|---|---|---|
| `protocolo` | JSON roto, no es un objeto, no cumple el esquema | sí (no, si el stream quedó desincronizado) |
| `base_datos` | MariaDB caída o la conexión se cortó | sí, se reconecta en el próximo pedido |
| `autenticacion` | el pool de procesos falló al verificar | se rechaza el login, se puede reintentar |
| `interno` | cualquier otro error (el detalle queda en el log, no se manda) | sí |

## Decisiones de diseño

- **AsyncIO con un solo event loop.** El trabajo del servidor es casi todo espera (socket,
  MariaDB, Redis), y una corrutina esperando no ocupa un thread: mantener muchas sucursales
  conectadas para recibir avisos es barato. Un thread o un proceso por cliente costaría más por
  conexión y obligaría a sincronizar el estado compartido. A cambio, nada puede bloquear el loop:
  la base va con `aiomysql`, bcrypt a un pool de procesos y el encolado en Celery a un thread.
  Las sesiones son un diccionario que solo toca el loop, sin `await` entre leer y escribir, así
  que dos logins de la misma sucursal no pueden pisarse.
- **Administración por socket Unix, sin contraseña.** El permiso de administrador lo da el canal,
  no un dato que manda el cliente: las acciones del monitor solo existen en el socket Unix, y una
  sucursal que las pida por TCP recibe "acción no reconocida". El acceso lo controla el sistema
  operativo con los permisos del archivo (el mismo modelo que `/var/run/docker.sock`). En Compose
  el socket vive en un volumen que solo montan el servidor y el monitor.
- **bcrypt en un pool de procesos.** bcrypt es lento a propósito (~0,2 s de CPU por login), y en
  el loop frenaría a todas las sucursales. Esta librería suelta el GIL, así que con threads
  también se paralelizaría (se midió); los procesos se eligieron porque sirven para cualquier
  trabajo de CPU y aíslan al servidor: si un proceso del pool muere, se contesta un error y se
  arma un pool nuevo. Un `BoundedSemaphore` limita los logins simultáneos y los contadores son
  `Value` con lock, porque `+=` no es atómico entre procesos. No va por Celery porque el login
  necesita la respuesta en el momento.
- **Qué va directo a la base y qué por Celery.** Si el cliente necesita el resultado para su
  respuesta (alta de un lote con código repetido, un lote que no existe), va directo. Lo que
  puede pasar después o no lo dispara ningún cliente (avisos, revisión de vencimientos, mails,
  limpieza) va por Celery. El servidor y los workers nunca se hablan: si los workers se caen, el
  CRUD sigue andando y las tareas esperan en la cola.
- **Capas: transporte, servicios e infraestructura.** El servidor solo sabe de sockets,
  sesiones y protocolo; los servicios deciden qué es un dato válido, qué se le contesta al
  usuario, qué se avisa y qué tiene que quedar en una misma transacción; los repositorios solo
  tienen SQL. Así la misma regla (por ejemplo, cuándo un lote genera una alerta) no queda
  repartida entre el servidor, los workers y las consultas.
- **Outbox transaccional para no perder avisos.** Guardar el lote en MariaDB y encolar su aviso
  en Redis son dos sistemas sin una transacción común: si el lote se confirmaba y Redis no
  respondía, el aviso se perdía. Ahora el servicio guarda el cambio y el evento en la tabla
  `outbox` en una misma transacción, y una corrutina del servidor (el relay) los encola en orden.
  El servidor la despierta después de cada cambio, y además revisa la tabla cada 5 s para tomar
  lo que dejan los workers y reintentar lo que no salió. Si Redis está caído, los eventos
  esperan; si el servidor se apaga, salen en el próximo arranque. Lo mismo pasa con los mails:
  la revisión de una sucursal guarda alertas, bajas y el evento del mail en una transacción. La
  entrega es *al menos una vez* (un evento se puede encolar y no llegar a marcarse), así que la
  tarea lleva el id del evento (`outbox-<id>`): `notificar_evento` no guarda dos avisos con la
  misma clave y `enviar_mail_alertas` no repite un mail ya anotado. El relay no usa
  `SELECT … FOR UPDATE`: hay uno solo (el servidor no se replica, porque las sesiones viven en
  su memoria) y los duplicados ya se descartan en los workers.
- **Primero se guarda el aviso, después se publica.** Pub/sub no guarda mensajes: si la sucursal
  no está conectada se pierde la 🔔, pero no el aviso, que queda en su historial. Por eso alcanza
  con pub/sub y no hace falta una cola por sucursal.
- **Mails: al menos una vez.** Que el SMTP acepte un mail y que el worker confirme la tarea en
  Redis no forman una transacción: si el worker muere entre las dos cosas, `acks_late` hace que
  otro repita la tarea, y un mail mandado no se puede deshacer. Exactamente una vez no se puede
  garantizar, así que se achica la ventana del duplicado. Cada mail enviado se anota en
  `mails_enviados` con el id de la tarea, que es el mismo en los reintentos y en una nueva
  entrega, y antes de mandar se consulta. El Message-ID sale del mismo id, así que si igual sale
  dos veces es el mismo mensaje y el cliente de correo puede descartar la copia. Se anota
  después de mandar y no antes: al revés, un worker que muere en el medio perdería el mail, y
  para una alerta de vencimiento es preferible un duplicado a una pérdida.
- **Encolar desde un thread, con timeouts propios.** `.delay()` es bloqueante y con Redis caído
  tarda segundos. Se encola desde un único thread, con `ignore_result=True` (sin eso Celery se
  suscribe al *result backend* y tardaba ~19 s en fallar). El límite de tiempo está en la
  conexión del thread (timeouts de socket de 2 s, un reintento) y no en la espera: un thread no
  se puede cortar desde afuera, y Python lo espera antes de terminar el proceso. Con un
  `wait_for` en la espera, si Redis dejaba de contestar el servidor seguía vivo después de
  apagarse, y el aviso que figuraba como fallido salía igual cuando Redis volvía. Al apagar,
  `cerrar()` descarta lo que no empezó y espera al envío en curso; lo que venía del outbox sigue
  pendiente ahí. Un timeout no dice si Redis recibió el pedido, y por eso las tareas son
  idempotentes por id.
- **Apagado ordenado.** SIGINT y SIGTERM disparan el apagado de afuera hacia adentro: se deja de
  aceptar conexiones, se avisa a cada sucursal, se cierran la suscripción a Redis, el socket del
  monitor y el relay del outbox, y al final la cola de encolado y el pool de procesos. Cada paso
  tiene un tiempo máximo, y Compose da 30 s (`stop_grace_period`) antes de un SIGKILL.
- **MariaDB y Redis.** Los datos son relacionales y la idempotencia se apoya en `UNIQUE` y
  transacciones. Redis cumple dos roles con un solo servicio: broker de Celery y canal pub/sub.

## Cómo correr

Requisito: Docker.

```bash
# Todo: MariaDB, Redis, servidor, workers, beat, Mailpit y Toxiproxy
docker compose up -d

# Una sucursal (cada "run" es otra; datos de ejemplo: "Super Vea Centro" o
# "Atomo Guaymallen", contraseña "1234")
docker compose run --rm client

# Monitor administrativo (alta de supermercados, estadísticas, forzar tareas)
docker compose run --rm monitor
```

Puertos que publica el compose:

| Puerto | Servicio | Desde dónde | Para qué |
|---|---|---|---|
| 8888 | servidor | todas las interfaces | las sucursales (TCP) |
| 3307 | MariaDB | solo `127.0.0.1` | desarrollo y tests desde la máquina |
| 6379 | Redis | solo `127.0.0.1` | desarrollo y tests desde la máquina |
| 8025 | Mailpit (web) | solo `127.0.0.1` | ver los mails enviados |
| 1025 | Mailpit (SMTP) | solo `127.0.0.1` | workers que corren fuera de Docker |
| 8474 | Toxiproxy (API) | solo `127.0.0.1` | cambiar la demora del SMTP o cortarlo |

Solo el 8888 queda abierto a la red. Redis no tiene contraseña, y desde él se pueden encolar
tareas o publicar avisos: si se pudiera llegar desde afuera, se saltearían el servidor y el
monitor. El monitor no usa ningún puerto: habla con el servidor por el socket Unix, a través de
un volumen que solo comparten esos dos contenedores.

- Se le puede conectar al servidor un cliente que corra fuera de Docker, en la misma máquina o
  en otra (`python -m src.client.client --host <ip>`, con Python 3.11+ y
  `pip install -r requirements.txt`).
- Para escalar los workers de mail: `docker compose up -d --scale worker-mail=N`.
- Los mails enviados se ven en la interfaz de Mailpit (http://localhost:8025).
- `docker compose stop server` (o `down`) le manda SIGTERM al servidor, que avisa a las
  sucursales conectadas y se apaga ordenado.

Si la base ya estaba creada con una versión anterior (el esquema solo se carga con el volumen
vacío), hay que aplicar la migración:

```bash
docker compose exec -T mariadb mariadb -ufresh_user -pfresh_pass fresh_db < docker/actualizar_base.sql
```

## Tests

```bash
pip install -r requirements-dev.txt
pytest                      # todos
pytest -m "not integracion" # solo los que no necesitan nada levantado
```

- **Unitarios:** framing y sus errores (mensajes pegados, JSON roto, mensaje a medias, largo
  máximo), esquemas por acción, sesiones, la cola de encolado (que no frene el event loop,
  que respete el orden, que use timeouts y que al cerrar espere al thread y descarte lo que no
  salió) y el relay del outbox (orden, id de la tarea, eventos que esperan si Redis no
  responde, que se despierte sin esperar al intervalo).
- **Integración** (con el compose levantado; si MariaDB o Redis no están, se saltean): las
  tareas de Celery contra la base real (reintento sin duplicar avisos, una alerta por día, baja
  y aviso en la misma transacción), el outbox (el cambio y su aviso se guardan juntos o no se
  guarda ninguno, también en la revisión con su mail) y el servidor real levantado en el puerto
  8899: login, sesión única, errores de protocolo, notificación en vivo y apagado con SIGTERM.

## Estructura

```
src/
├── server/
│   ├── server.py          arranque y apagado: arma las piezas y maneja las señales
│   ├── clientes.py        login y pedidos de cada sucursal
│   ├── sesiones.py        sesiones activas (una por sucursal)
│   ├── notificaciones.py  reenvía los avisos que llegan por Redis
│   ├── outbox.py          relay: pasa a Celery los eventos del outbox
│   ├── comandos_admin.py  comandos del monitor por el socket Unix
│   ├── tareas.py          encola en Celery sin frenar el event loop
│   └── errores.py         códigos de error y respuestas
├── servicios/       reglas del negocio: lotes, sucursales, notificaciones, vencimientos
├── client/          cliente CLI (menú + escucha de notificaciones push)
├── monitor/         monitor administrativo (UDS, request-response)
├── auth/            pool de autenticación: procesos, semáforo, memoria compartida
├── workers/         Celery: tareas, colas y simulación de carga
├── shared/          config, protocolo (framing), esquemas por acción, logger
└── infrastructure/  conexiones a MariaDB/Redis, transacciones y repositorios (solo SQL)
doc/                 propuesta conceptual: entidades, funcionalidades y diagramas
tests/               pytest: unitarios + integración (marcador "integracion")
```
