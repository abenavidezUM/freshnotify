"""
Servicios: las reglas del negocio. Qué es un lote o una sucursal válidos,
qué se le contesta al usuario, qué se avisa y qué tiene que quedar en una
misma transacción.

Los usan el servidor (para las sucursales y el monitor) y los workers. No
saben de sockets ni de sesiones, y para la base usan los repositorios de
src/infrastructure, que solo tienen SQL.

Los del servidor son async (aiomysql) y vencimientos es sincrónico, porque
lo usan los workers.
"""
