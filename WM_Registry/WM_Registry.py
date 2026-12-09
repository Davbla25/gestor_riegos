#########################################################################
# WM_Registry: alta, baja y credenciales de las estaciones de riego (WS)
#########################################################################
#API REST con HTTPS. Las WS se dan de alta aquí y reciben un token que después usarán para autenticarse en
#WM_Central. El Registry solo escribe en la tabla credenciales de la BD compartida, y Central la lee: así Central
#puede seguir validando tokens aunque el Registry esté caído
import os
import sys
import hmac
import time
import hashlib
import secrets
import sqlite3
from datetime import datetime
from flask import Flask, request
from common import bd_compartida

# Códigos de colores ANSI para la consola
VERDE = "\033[92m"
ROJO = "\033[91m"
AZUL = "\033[94m"
RESET = "\033[0m"

#########################################################################
# Configuración
#########################################################################
#la ruta de la BD (DB_PATH) la lee common/bd_compartida.py
API_KEY = os.environ.get("REGISTRY_API_KEY")
TOKEN_HORAS = float(os.environ.get("TOKEN_HORAS", "24"))
PUERTO = int(os.environ.get("REGISTRY_PORT", "8443"))
#certificado y clave privada del servidor para el HTTPS. Son los mismos que usa Central para el TLS de las
#estaciones (los crea scripts/generar_certificado.sh), así las WS solo necesitan un .crt para validar los dos
CERT_FILE = os.environ.get("CERT_FILE", "certs/central.crt")
KEY_FILE = os.environ.get("KEY_FILE", "certs/central.key")

app = Flask(__name__)


#########################################################################
# Base de datos
#########################################################################
#La BD la usan a la vez Central, Registry y API_Central. Para que todos se conecten igual (modo WAL y espera
#si otro proceso está escribiendo) y usen el mismo esquema, todo pasa por common/bd_compartida.py
def conectar():
    return bd_compartida.conectar()


def iniciar_bd():
    #Crea las tablas compartidas si no existen (si ya las creó Central, no se tocan)
    conexion = conectar()
    try:
        with conexion:
            bd_compartida.crear_tablas_compartidas(conexion.cursor())
    finally:
        conexion.close()


#########################################################################
# Utilidades
#########################################################################
def hash_token(token):
    #Guardamos solo el SHA-256 del token: si alguien roba la BD no puede usar los tokens
    return hashlib.sha256(token.encode('utf-8')).hexdigest()


def nuevo_token():
    #Devuelve el token (para entregarlo una única vez), su hash (para la BD) y su caducidad
    token = secrets.token_urlsafe(32)
    caduca = time.time() + TOKEN_HORAS * 3600
    return token, hash_token(token), caduca


def fecha_iso(instante):
    #time.time() -> "2026-12-08T10:31:02"
    return datetime.fromtimestamp(instante).isoformat(timespec="seconds")


def campo_valido(valor):
    #Texto no vacío y sin '#', que es el separador del protocolo de sockets
    return isinstance(valor, str) and valor.strip() != "" and "#" not in valor


def error(mensaje, codigo):
    return {"error": mensaje}, codigo


#########################################################################
# Autenticación de quien llama (WS, Postman...)
#########################################################################
@app.before_request
def comprobar_api_key():
    #Se ejecuta antes de CUALQUIER ruta. Si devuelve algo, Flask responde eso y no llega a la ruta
    recibida = request.headers.get("X-API-Key", "")
    #compare_digest tarda lo mismo acierte o falle, para no dar pistas a quien prueba claves
    if not hmac.compare_digest(recibida.encode('utf-8'), API_KEY.encode('utf-8')):
        print(f"{ROJO}[ACCESO DENEGADO] Petición sin API key válida desde {request.remote_addr}{RESET}")
        return error("API key ausente o incorrecta", 401)


#########################################################################
# Rutas de la API
#########################################################################
@app.post("/estaciones")
def alta():
    datos = request.get_json(silent=True)
    #silent=True: si el cuerpo no es JSON válido devuelve None en vez de cortar con un error
    if not isinstance(datos, dict):
        return error("El cuerpo debe ser un JSON con 'id' y 'ubicacion'", 400)
    id_ws, ubicacion = datos.get("id"), datos.get("ubicacion")
    if not campo_valido(id_ws) or not campo_valido(ubicacion):
        return error("'id' y 'ubicacion' son obligatorios y no pueden contener '#'", 400)
    id_ws, ubicacion = id_ws.strip(), ubicacion.strip()

    token, hash_t, caduca = nuevo_token()
    conexion = conectar()
    try:
        with conexion:
            conexion.execute("INSERT INTO credenciales VALUES (?, ?, ?, ?, ?)",
                             (id_ws, ubicacion, hash_t, caduca, time.time()))
    except sqlite3.IntegrityError:
        #id_estacion es PRIMARY KEY: la BD rechaza el duplicado aunque lleguen dos altas a la vez
        return error(f"La estación {id_ws} ya está registrada", 409)
    finally:
        conexion.close()

    print(f"{VERDE}[ALTA] Estación {id_ws} registrada en {ubicacion} desde {request.remote_addr}{RESET}")
    #el token solo se devuelve aquí y al renovarlo: después ya no se puede recuperar
    return {"id": id_ws, "token": token, "caduca": fecha_iso(caduca)}, 201


@app.get("/estaciones/<id_ws>")
def consultar(id_ws):
    conexion = conectar()
    try:
        fila = conexion.execute("SELECT ubicacion, caduca FROM credenciales WHERE id_estacion = ?",
                                (id_ws,)).fetchone()
    finally:
        conexion.close()
    if fila is None:
        return error(f"La estación {id_ws} no está registrada", 404)
    ubicacion, caduca = fila
    #nunca devolvemos el token ni su hash
    return {"id": id_ws, "ubicacion": ubicacion, "caduca": fecha_iso(caduca),
            "caducado": time.time() > caduca}, 200


@app.put("/estaciones/<id_ws>/token")
def renovar_token(id_ws):
    token, hash_t, caduca = nuevo_token()
    conexion = conectar()
    try:
        with conexion:
            cursor = conexion.execute("UPDATE credenciales SET hash_token = ?, caduca = ? WHERE id_estacion = ?",
                                      (hash_t, caduca, id_ws))
    finally:
        conexion.close()
    #rowcount = filas modificadas: 0 significa que esa estación no existe
    if cursor.rowcount == 0:
        return error(f"La estación {id_ws} no está registrada", 404)
    #al sobrescribir el hash, el token anterior deja de valer
    print(f"{AZUL}[TOKEN] Token renovado para {id_ws} desde {request.remote_addr}{RESET}")
    return {"token": token, "caduca": fecha_iso(caduca)}, 200


@app.delete("/estaciones/<id_ws>")
def baja(id_ws):
    conexion = conectar()
    try:
        with conexion:
            cursor = conexion.execute("DELETE FROM credenciales WHERE id_estacion = ?", (id_ws,))
    finally:
        conexion.close()
    if cursor.rowcount == 0:
        return error(f"La estación {id_ws} no está registrada", 404)
    #Central verá que ya no está en credenciales y, si está conectada, la desconectará (contratos, apartado 6.6)
    print(f"{AZUL}[BAJA] Estación {id_ws} dada de baja desde {request.remote_addr}{RESET}")
    return "", 204


#########################################################################
# Errores generales
#########################################################################
@app.errorhandler(sqlite3.Error)
def bd_no_disponible(e):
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
        sys.exit(f"{ROJO}[ERROR] Falta la variable REGISTRY_API_KEY{RESET}")
    for fichero in (CERT_FILE, KEY_FILE):
        if not os.path.isfile(fichero):
            sys.exit(f"{ROJO}[ERROR] No se encuentra {fichero}: indica CERT_FILE y KEY_FILE{RESET}")
    iniciar_bd()
    print(f"{VERDE}[INFO] WM_Registry escuchando por HTTPS en el puerto {PUERTO} (BD: {bd_compartida.RUTA_BD}){RESET}")
    #0.0.0.0: acepta conexiones de otros equipos (y desde fuera del contenedor), no solo de este
    #ssl_context: Flask cifra con TLS usando el certificado y la clave privada -> HTTPS
    app.run(host="0.0.0.0", port=PUERTO, ssl_context=(CERT_FILE, KEY_FILE))
