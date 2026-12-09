#########################################################################
# API_Central: API REST con el estado del sistema (para el Front y WM_W)
#########################################################################
#Es un proceso aparte de WM_Central: si uno de los dos cae, el otro sigue funcionando.
#No habla con WM_Central por la red: los dos usan la misma BD compartida (common/bd_compartida.py).
#  - Lectura (sin clave): estado de las estaciones, riegos, operarios, clima y eventos. La usa el Front.
#  - Escritura (con X-API-Key): el clima que envía WM_W. Central lo lee de la BD cada segundo.
#Nunca devuelve tokens ni claves de cifrado: solo su estado.
import os
import sys
import hmac
import time
import sqlite3
from datetime import datetime
from flask import Flask, request
from common import bd_compartida
from common import auditoria

# Códigos de colores ANSI para la consola
VERDE = "\033[92m"
ROJO = "\033[91m"
RESET = "\033[0m"

#########################################################################
# Configuración
#########################################################################
#la ruta de la BD (DB_PATH) la lee common/bd_compartida.py
PUERTO = int(os.environ.get("API_CENTRAL_PORT", "8000"))
#Clave que debe mandar WM_W en la cabecera X-API-Key para poder escribir (nunca en el código: .env)
API_KEY = os.environ.get("API_CENTRAL_KEY")
#Cuántos riegos o eventos se devuelven como mucho: el Front pregunta cada 2 s y el histórico solo crece
ULTIMOS_POR_DEFECTO = 100
ULTIMOS_MAXIMO = 500

app = Flask(__name__)


#########################################################################
# Base de datos
#########################################################################
def iniciar_bd():
    #Crea las tablas que falten. Así la API funciona aunque Central no haya arrancado nunca con esta BD
    #(por ejemplo, tras un despliegue nuevo): devuelve listas vacías en vez de "no such table"
    conexion = bd_compartida.conectar()
    try:
        with conexion:
            bd_compartida.crear_tablas_compartidas(conexion.cursor())
    finally:
        conexion.close()


def consultar(sql, parametros=()):
    #Devuelve todas las filas como diccionarios ({"columna": valor}), que es lo que se convierte a JSON
    conexion = bd_compartida.conectar()
    try:
        conexion.row_factory = sqlite3.Row
        return [dict(fila) for fila in conexion.execute(sql, parametros).fetchall()]
    finally:
        conexion.close()


#########################################################################
# Utilidades
#########################################################################
def fecha_iso(instante):
    #time.time() -> "2026-12-08T10:31:02" (None si no hay fecha)
    if instante is None:
        return None
    return datetime.fromtimestamp(instante).isoformat(timespec="seconds")


def error(mensaje, codigo):
    return {"error": mensaje}, codigo


def leer_ultimos():
    #Lee el parámetro ?ultimos=N. Devuelve el número, o None si no es un entero entre 1 y ULTIMOS_MAXIMO
    try:
        ultimos = int(request.args.get("ultimos", ULTIMOS_POR_DEFECTO))
    except ValueError:
        return None
    return ultimos if 1 <= ultimos <= ULTIMOS_MAXIMO else None


#########################################################################
# CORS
#########################################################################
@app.after_request
def permitir_cors(respuesta):
    #El Front es una página web servida desde otro puerto (otro "origen"). Sin estas cabeceras el navegador
    #bloquea sus peticiones a esta API aunque el servidor conteste. La lectura es pública, así que permitimos
    #cualquier origen; la escritura sigue protegida por la X-API-Key
    respuesta.headers["Access-Control-Allow-Origin"] = "*"
    respuesta.headers["Access-Control-Allow-Methods"] = "GET, PUT, OPTIONS"
    respuesta.headers["Access-Control-Allow-Headers"] = "Content-Type, X-API-Key"
    return respuesta


#########################################################################
# Estaciones
#########################################################################
def estado_estaciones():
    #Junta lo que sabe cada módulo de cada estación. Cada tabla la escribe uno distinto:
    #  credenciales (Registry), estaciones y claves (Central), clima (esta API, con lo que manda WM_W)
    ahora = time.time()
    estaciones = {f["id"]: f for f in consultar("SELECT * FROM estaciones")}
    credenciales = {f["id_estacion"]: f for f in consultar("SELECT id_estacion, ubicacion, caduca FROM credenciales")}
    claves = {f["id_estacion"]: f for f in consultar("SELECT id_estacion, clave IS NOT NULL AS tiene_clave, revocada FROM claves")}
    clima = {f["id_estacion"]: f for f in consultar("SELECT id_estacion, alerta FROM clima")}
    #último evento de cifrado de cada estación: si es un ERROR, la incidencia sigue abierta
    #(Central audita cuándo empieza y cuándo se resuelve, ver abrir/cerrar_incidencia_cifrado)
    cifrado = {f["quien"]: f["resultado"] for f in consultar(
        """SELECT quien, resultado FROM auditoria WHERE id IN
           (SELECT MAX(id) FROM auditoria WHERE accion = 'ERROR_CIFRADO' GROUP BY quien)""")}

    resultado = []
    #una estación puede estar dada de alta en el Registry y no haberse autenticado todavía en Central
    for id_ws in sorted(set(estaciones) | set(credenciales)):
        est = estaciones.get(id_ws, {})
        cred = credenciales.get(id_ws)
        clave = claves.get(id_ws)

        if not cred:
            token = "SIN_TOKEN"
        elif cred["caduca"] < ahora:
            token = "CADUCADO"
        else:
            token = "VIGENTE"

        if not clave:
            estado_clave = "SIN_CLAVE"
        elif clave["revocada"]:
            estado_clave = "REVOCADA"
        elif clave["tiene_clave"]:
            estado_clave = "ACTIVA"
        else:
            estado_clave = "SIN_CLAVE"

        estado = est.get("estado")
        #la incidencia solo tiene sentido mientras la estación está conectada
        conectada = estado not in (None, "DESCONECTADA")

        resultado.append({
            "id": id_ws,
            "ubicacion": est.get("ubicacion") or (cred["ubicacion"] if cred else None),
            #None = dada de alta en el Registry pero aún no se ha autenticado en Central
            "estado": estado,
            "operario": est.get("operario_actual"),
            "caudal": est.get("caudal"),
            "volumen": est.get("volumen"),
            "registrada": cred is not None,
            "token": token,
            "token_caduca": fecha_iso(cred["caduca"]) if cred else None,
            "clave": estado_clave,
            "alerta_clima": bool(clima[id_ws]["alerta"]) if id_ws in clima else False,
            "incidencia": conectada and cifrado.get(id_ws) == "ERROR",
        })
    return resultado


@app.get("/estaciones")
def listar_estaciones():
    return estado_estaciones(), 200


@app.get("/estaciones/<id_ws>")
def consultar_estacion(id_ws):
    for estacion in estado_estaciones():
        if estacion["id"] == id_ws:
            return estacion, 200
    return error(f"La estación {id_ws} no existe", 404)


#########################################################################
# Operarios, riegos, clima y eventos
#########################################################################
@app.get("/operarios")
def listar_operarios():
    return consultar("SELECT id, nombre FROM operarios ORDER BY id"), 200


@app.get("/riegos")
def listar_riegos():
    #?en_curso=1 -> solo los riegos abiertos (fin vacío). Sin él, el histórico, del más reciente al más antiguo
    ultimos = leer_ultimos()
    if ultimos is None:
        return error(f"'ultimos' debe ser un entero entre 1 y {ULTIMOS_MAXIMO}", 400)
    filtro = "WHERE fin IS NULL" if request.args.get("en_curso") == "1" else ""
    riegos = consultar(f"""SELECT id_estacion, operario, inicio, fin, volumen, motivo_fin FROM riegos {filtro}
                           ORDER BY inicio DESC LIMIT ?""", (ultimos,))
    for riego in riegos:
        riego["inicio"] = fecha_iso(riego["inicio"])
        riego["fin"] = fecha_iso(riego["fin"])
    return riegos, 200


@app.get("/clima")
def listar_clima():
    climas = consultar("""SELECT id_estacion, ciudad, temperatura, condicion, alerta, disponible, mensaje, actualizado
                          FROM clima ORDER BY id_estacion""")
    for clima in climas:
        #en SQLite los booleanos son 0/1: los devolvemos como true/false para el Front
        clima["alerta"] = bool(clima["alerta"])
        clima["disponible"] = bool(clima["disponible"])
        clima["actualizado"] = fecha_iso(clima["actualizado"])
    return climas, 200


@app.get("/eventos")
def listar_eventos():
    #Últimos eventos de la auditoría, del más reciente al más antiguo: mensajes, errores y alertas para el Front.
    #La auditoría nunca guarda tokens ni claves, así que se puede mostrar tal cual
    ultimos = leer_ultimos()
    if ultimos is None:
        return error(f"'ultimos' debe ser un entero entre 1 y {ULTIMOS_MAXIMO}", 400)
    return consultar("""SELECT fecha, quien, ip, accion, resultado, descripcion FROM auditoria
                        ORDER BY id DESC LIMIT ?""", (ultimos,)), 200


#########################################################################
# Escritura: clima enviado por WM_W
#########################################################################
def clave_correcta():
    #compare_digest tarda lo mismo acierte o falle, para no dar pistas a quien prueba claves
    recibida = request.headers.get("X-API-Key", "")
    return hmac.compare_digest(recibida.encode('utf-8'), API_KEY.encode('utf-8'))


def es_numero(valor):
    #en Python True/False también son números: los descartamos
    return isinstance(valor, (int, float)) and not isinstance(valor, bool)


@app.put("/clima/<id_ws>")
def guardar_clima(id_ws):
    if not clave_correcta():
        print(f"{ROJO}[ACCESO DENEGADO] PUT /clima/{id_ws} sin API key válida desde {request.remote_addr}{RESET}")
        auditoria.registrar_evento(None, request.remote_addr, "AUTENTICACION", "ERROR",
                                   f"PUT /clima/{id_ws} rechazado: API key ausente o incorrecta")
        return error("API key ausente o incorrecta", 401)

    datos = request.get_json(silent=True)
    #silent=True: si el cuerpo no es JSON válido devuelve None en vez de cortar con un error
    if not isinstance(datos, dict) or not isinstance(datos.get("ciudad"), str) or not datos["ciudad"].strip():
        return error("El cuerpo debe ser un JSON con 'ciudad'", 400)
    ciudad = datos["ciudad"].strip()
    disponible = datos.get("disponible", True)
    if disponible is False:
        mensaje = datos.get("mensaje")
        if not isinstance(mensaje, str):
            return error("Si 'disponible' es false hace falta 'mensaje'", 400)
    elif not (es_numero(datos.get("temperatura")) and isinstance(datos.get("condicion"), str)
              and isinstance(datos.get("alerta"), bool)):
        return error("Hacen falta 'temperatura' (número), 'condicion' (texto) y 'alerta' (true/false)", 400)

    #la estación tiene que existir: dada de alta en el Registry o conocida por Central
    if not consultar("""SELECT id_estacion FROM credenciales WHERE id_estacion = ?
                        UNION SELECT id FROM estaciones WHERE id = ?""", (id_ws, id_ws)):
        return error(f"La estación {id_ws} no existe", 404)

    anterior = consultar("SELECT alerta, disponible FROM clima WHERE id_estacion = ?", (id_ws,))
    alerta_antes = bool(anterior[0]["alerta"]) if anterior else False
    disponible_antes = bool(anterior[0]["disponible"]) if anterior else True

    conexion = bd_compartida.conectar()
    try:
        with conexion:
            if disponible is False:
                #OpenWeather no responde: se avisa, pero NO se toca la alerta vigente (ni la última lectura):
                #si no sabemos qué tiempo hace, no levantamos una alerta que podía seguir siendo necesaria
                conexion.execute("""INSERT INTO clima (id_estacion, ciudad, disponible, mensaje, actualizado)
                    VALUES (?, ?, 0, ?, ?) ON CONFLICT(id_estacion) DO UPDATE SET ciudad = excluded.ciudad,
                    disponible = 0, mensaje = excluded.mensaje, actualizado = excluded.actualizado""",
                    (id_ws, ciudad, mensaje, time.time()))
            else:
                conexion.execute("""INSERT INTO clima VALUES (?, ?, ?, ?, ?, 1, NULL, ?)
                    ON CONFLICT(id_estacion) DO UPDATE SET ciudad = excluded.ciudad, temperatura = excluded.temperatura,
                    condicion = excluded.condicion, alerta = excluded.alerta, disponible = 1, mensaje = NULL,
                    actualizado = excluded.actualizado""",
                    (id_ws, ciudad, datos["temperatura"], datos["condicion"], int(datos["alerta"]), time.time()))
    finally:
        conexion.close()

    #Solo se muestran y se auditan los cambios: WM_W manda una lectura cada 4 s
    ip = request.remote_addr
    if disponible is False and disponible_antes:
        print(f"{ROJO}[CLIMA] {id_ws} ({ciudad}): OpenWeather no responde. Se mantiene la alerta vigente{RESET}")
        auditoria.registrar_evento("WM_W", ip, "ERROR", "ERROR", f"Clima de {id_ws} ({ciudad}) no disponible: {mensaje}")
    elif disponible is not False:
        if not disponible_antes:
            print(f"{VERDE}[CLIMA] {id_ws} ({ciudad}): OpenWeather vuelve a responder{RESET}")
            auditoria.registrar_evento("WM_W", ip, "ERROR", "OK", f"Clima de {id_ws} ({ciudad}) disponible de nuevo")
        if datos["alerta"] and not alerta_antes:
            print(f"{ROJO}[CLIMA] ALERTA en {id_ws} ({ciudad}): {datos['temperatura']} °C, {datos['condicion']}{RESET}")
            auditoria.registrar_evento("WM_W", ip, "ALERTA_CLIMA", "OK",
                                       f"Alerta de clima en {id_ws} ({ciudad}): {datos['temperatura']} °C, {datos['condicion']}")
        elif not datos["alerta"] and alerta_antes:
            print(f"{VERDE}[CLIMA] Fin de la alerta en {id_ws} ({ciudad}): {datos['temperatura']} °C, {datos['condicion']}{RESET}")
            auditoria.registrar_evento("WM_W", ip, "FIN_ALERTA_CLIMA", "OK",
                                       f"Fin de la alerta de clima en {id_ws} ({ciudad}): {datos['temperatura']} °C, {datos['condicion']}")

    alerta_ahora = alerta_antes if disponible is False else datos["alerta"]
    return {"id": id_ws, "alerta": alerta_ahora, "disponible": disponible is not False}, 200


#########################################################################
# Errores generales
#########################################################################
@app.errorhandler(sqlite3.Error)
def bd_no_disponible(e):
    #también salta si Central todavía no ha creado sus tablas (no such table)
    print(f"{ROJO}[ERROR BD] {e}{RESET}")
    return error("Base de datos no disponible, inténtalo más tarde", 503)


@app.errorhandler(404)
def ruta_desconocida(e):
    #para que las rutas inexistentes también respondan en JSON y no con una página HTML
    return error("Ruta no encontrada", 404)


@app.errorhandler(405)
def metodo_no_permitido(e):
    return error("Método no permitido en esta ruta", 405)


#########################################################################
# Arranque
#########################################################################
if __name__ == "__main__":
    if not API_KEY:
        sys.exit(f"{ROJO}[ERROR] Falta la variable API_CENTRAL_KEY{RESET}")
    try:
        iniciar_bd()
    except sqlite3.Error as e:
        #no tumbamos la API: las peticiones responderán 503 hasta que la BD esté disponible
        print(f"{ROJO}[ERROR BD] No se han podido crear las tablas: {e}{RESET}")
    print(f"{VERDE}[INFO] API_Central escuchando por HTTP en el puerto {PUERTO} (BD: {bd_compartida.RUTA_BD}){RESET}")
    #0.0.0.0: acepta conexiones de otros equipos (y desde fuera del contenedor), no solo de este
    app.run(host="0.0.0.0", port=PUERTO)
