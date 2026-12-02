-- Cambios para una base que ya estaba creada (schema.sql solo corre con el
-- volumen vacío). Se puede correr más de una vez:
--   docker compose exec -T mariadb mariadb -ufresh_user -pfresh_pass fresh_db < docker/actualizar_base.sql

-- Anti-duplicados de alertas en la base
ALTER TABLE notificaciones
    ADD COLUMN IF NOT EXISTS clave VARCHAR(120) DEFAULT NULL,
    ADD UNIQUE INDEX IF NOT EXISTS supermercado_id_clave (supermercado_id, clave);

-- Mail del encargado de cada sucursal
ALTER TABLE supermercados ADD COLUMN IF NOT EXISTS email VARCHAR(150) DEFAULT NULL AFTER umbral_dias;
UPDATE supermercados SET email = 'encargado@supervea-centro.test'  WHERE id = 1 AND email IS NULL;
UPDATE supermercados SET email = 'encargado@atomo-guaymallen.test' WHERE id = 2 AND email IS NULL;

-- Mails que ya salieron (para no repetirlos si la tarea vuelve)
CREATE TABLE IF NOT EXISTS mails_enviados (
    tarea_id     VARCHAR(64) PRIMARY KEY,
    destinatario VARCHAR(150) NOT NULL,
    enviado_en   DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- Outbox: tareas de Celery pendientes de encolar
CREATE TABLE IF NOT EXISTS outbox (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    supermercado_id INT NOT NULL,
    tarea           VARCHAR(50) NOT NULL,
    argumentos      TEXT NOT NULL,
    creado_en       DATETIME DEFAULT CURRENT_TIMESTAMP,
    enviado_en      DATETIME DEFAULT NULL,
    FOREIGN KEY (supermercado_id) REFERENCES supermercados(id),
    INDEX pendientes (enviado_en, id)
);
