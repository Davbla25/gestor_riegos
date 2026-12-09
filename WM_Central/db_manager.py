import time
import hashlib
import hmac
from common import bd_compartida

#Ruta de la base de datos (variable de entorno DB_PATH). La comparten WM_Central, WM_Registry y API_Central
ruta_bd = bd_compartida.RUTA_BD

MOTIVO_NORMAL = "NORMAL"                #fin de riego pedido desde la estación, un operario o CENTRAL
MOTIVO_FUGA = "FUGA"                    #la estación ha detectado una fuga
MOTIVO_BLOQUEO = "BLOQUEO"              #CENTRAL ha puesto la estación fuera de servicio
MOTIVO_DESCONEXION = "DESCONEXION"      #se ha perdido la conexión con la estación
MOTIVO_REINICIO = "REINICIO_CENTRAL"    #la central se reinició con el riego abierto
MOTIVO_INTERRUMPIDO = "INTERRUMPIDO"    #la estación se registró de nuevo (o se abrió otro riego) con este abierto
MOTIVO_REVOCACION = "REVOCACION"        #CENTRAL ha revocado la clave de cifrado de la estación
MOTIVO_BAJA = "BAJA"                    #la estación se ha dado de baja en WM_Registry

def iniciar_bd():
    #Hacemos conexión con la base de datos, si no existe la creamos
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()

    #Creamos la tabla de las estaciones, donde se guarda su id, ubicación y estado
    cursor.execute('''CREATE TABLE IF NOT EXISTS estaciones
    (id TEXT PRIMARY KEY ,
    ubicacion TEXT,
    operario_actual TEXT,
    caudal TEXT,
    volumen REAL,
    estado TEXT CHECK( estado IN ('DISPONIBLE', 'SOLICITADA', 'FUGA', 'PARADA', 'REGANDO', 'DESCONECTADA')))''' )
    #El estado solo puede estar en determinados valores indicados en la documentación

    #El bloqueo se guarda aparte del estado: el estado cambia al desconectarse o al haber una fuga, pero la orden de
    #bloqueo de la central sigue vigente hasta que la propia central la levante.
    #Si la tabla es de una versión anterior no tiene la columna, así que la añadimos
    cursor.execute("PRAGMA table_info(estaciones)")
    if "bloqueo_manual" not in [columna[1] for columna in cursor.fetchall()]:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN bloqueo_manual INTEGER NOT NULL DEFAULT 0")

    #Tablas que compartimos con WM_Registry y API_Central (credenciales, claves, clima y auditoría)
    bd_compartida.crear_tablas_compartidas(cursor)

    cursor.execute('''CREATE TABLE IF NOT EXISTS operarios
        (id TEXT PRIMARY KEY ,
        nombre TEXT )''' )

    #Registro permanente de cada riego. Un riego está ABIERTO mientras su columna fin está vacía (NULL).
    #inicio y fin son horas (time.time()), así que la duración es fin - inicio.
    #actualizado guarda la hora de la última métrica: si la central cae con un riego abierto, es la mejor hora de fin que conocemos
    cursor.execute('''CREATE TABLE IF NOT EXISTS riegos
        (id INTEGER PRIMARY KEY AUTOINCREMENT,
        id_estacion TEXT NOT NULL,
        operario TEXT,
        inicio REAL NOT NULL,
        actualizado REAL NOT NULL,
        fin REAL,
        volumen REAL DEFAULT 0,
        motivo_fin TEXT)''' )

     #si la central se paró con riegos abiertos, los cerramos con la hora de su última actualización
    cursor.execute("UPDATE riegos SET fin = actualizado, motivo_fin = ? WHERE fin IS NULL", (MOTIVO_REINICIO,))
    huerfanos = cursor.rowcount
 
    #al iniciar la central, debe mostrar todas las estaciones registradas. El estado no lo conoce, por los borramos
    cursor.execute("UPDATE estaciones SET  estado = 'DESCONECTADA', operario_actual = NULL ")
    #guardamos la lista de estaciones
    cursor.execute('''SELECT id, ubicacion FROM estaciones ''')
    estaciones = cursor.fetchall()
    #cerramos conexión
    cursor.close()
    conexion.commit()
    conexion.close()
    #devolvemos la lista de las estaciones
    return estaciones


def registrar_estacion(id_estacion, ubicacion):
    #Hacemos conexión con la base de datos, si no existe la creamos
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    #insertamos la estación, si existe simplemente modificamos los datos
    #(no usamos REPLACE porque borra la fila entera y se perdería el bloqueo)
    cursor.execute("""INSERT INTO estaciones (id, ubicacion, estado) VALUES (?, ?, 'DISPONIBLE')
                   ON CONFLICT(id) DO UPDATE SET ubicacion = excluded.ubicacion, operario_actual = NULL,
                   caudal = NULL, volumen = NULL,
                   estado = CASE WHEN bloqueo_manual = 1 THEN 'PARADA' ELSE 'DISPONIBLE' END""",
                   (id_estacion, ubicacion))
    #con alerta de clima vigente tampoco puede regar: también la dejamos PARADA (sin marcar bloqueo_manual,
    #así cuando acabe la alerta Central sabe que puede activarla)
    cursor.execute("""UPDATE estaciones SET estado = 'PARADA' WHERE id = ?
                   AND EXISTS (SELECT 1 FROM clima WHERE id_estacion = ? AND alerta = 1)""",
                   (id_estacion, id_estacion))
    #cerramos conexión
    cursor.close()
    conexion.commit()
    conexion.close()
    
def listar_estaciones():
    # Consulta de solo lectura para el panel de control de la Central
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT id, ubicacion, estado, operario_actual, caudal, volumen FROM estaciones")
    filas = cursor.fetchall()
    cursor.close()
    conexion.close()
    return filas
########################################################################
# FUNCIONES DE MÉTRICAS
#########################################################################
def actualizar_metricas(id_estacion, caudal, volumen):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET  caudal = ?, volumen = ? WHERE id = ?", (caudal, volumen, id_estacion))
    cursor.close()
    conexion.commit()
    conexion.close()

def obtener_volumen(id_estacion):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT volumen FROM estaciones WHERE id = ?", (id_estacion,))
    resultado = cursor.fetchone()
    cursor.close()
    conexion.close()
    # Devolvemos el volumen si existe, o 0 por defecto
    return resultado[0] if resultado and resultado[0] else 0
#########################################################################
# FUNCIONES DE RIEGOS (registro permanente)
#########################################################################
def abrir_riego(id_estacion, operario):
    #Registra el inicio de un riego. Una estación solo puede tener un riego abierto a la vez
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    ahora = time.time()
    #red de seguridad: si por cualquier motivo quedó un riego abierto, lo cerramos antes de abrir el nuevo
    cursor.execute("UPDATE riegos SET fin = actualizado, motivo_fin = ? WHERE id_estacion = ? AND fin IS NULL",
                   (MOTIVO_INTERRUMPIDO, id_estacion))
    cursor.execute("INSERT INTO riegos (id_estacion, operario, inicio, actualizado, volumen) VALUES (?, ?, ?, ?, 0)",
                   (id_estacion, operario, ahora, ahora))
    cursor.close()
    conexion.commit()
    conexion.close()
 
def actualizar_volumen_riego(id_estacion, volumen):
    #La estación envía el volumen ACUMULADO, así que se sustituye, no se suma
    try:
        volumen = float(volumen)
    except (TypeError, ValueError):
        return
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE riegos SET volumen = ?, actualizado = ? WHERE id_estacion = ? AND fin IS NULL",
                   (volumen, time.time(), id_estacion))
    cursor.close()
    conexion.commit()
    conexion.close()
 
def cerrar_riego(id_estacion, motivo, volumen_final=None):
    #Cierra el riego abierto de la estación. Devuelve un diccionario con el resumen, o None si no había ninguno abierto
    #(así se puede llamar desde varios sitios sin miedo a cerrar dos veces)
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT id, operario, inicio, volumen FROM riegos WHERE id_estacion = ? AND fin IS NULL", (id_estacion,))
    fila = cursor.fetchone()
    if fila is None:
        cursor.close()
        conexion.close()
        return None
    id_riego, operario, inicio, volumen = fila
    #si la estación nos da el volumen final, manda sobre la última métrica
    if volumen_final is not None:
        volumen = volumen_final
    fin = time.time()
    #el AND fin IS NULL evita cerrar dos veces el mismo riego si dos hilos coinciden
    cursor.execute("UPDATE riegos SET fin = ?, volumen = ?, motivo_fin = ? WHERE id = ? AND fin IS NULL",
                   (fin, volumen, motivo, id_riego))
    cerrado = cursor.rowcount == 1
    cursor.close()
    conexion.commit()
    conexion.close()
    if not cerrado:
        return None
    return {"operario": operario, "volumen": volumen or 0, "duracion": fin - inicio, "motivo": motivo}
 
def corregir_volumen_ultimo_riego(id_estacion, volumen):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT id, volumen, operario, inicio, fin, motivo_fin FROM riegos WHERE id_estacion = ? ORDER BY id DESC LIMIT 1", (id_estacion,))
    fila = cursor.fetchone()
    resumen = None
    if fila is not None:
        id_riego, vol_ant, operario, inicio, fin, motivo = fila
        vol_final = vol_ant
        # Actualizamos solo si hay un volumen mayor
        if volumen is not None and volumen > (vol_ant or 0):
            cursor.execute("UPDATE riegos SET volumen = ? WHERE id = ?", (volumen, id_riego))
            vol_final = volumen
        
        duracion = (fin if fin else time.time()) - inicio
        resumen = {"operario": operario, "volumen": vol_final, "duracion": duracion, "motivo": motivo}
        
    cursor.close()
    conexion.commit()
    conexion.close()
    return resumen

def recuperar_estado_riego(id_estacion, volumen_actual):
    #Reabre el último riego de la estación si de verdad es el que sigue en marcha. Devuelve True si lo ha reabierto
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    # Buscamos el último riego registrado de esta estación
    cursor.execute("SELECT id, operario, volumen, motivo_fin FROM riegos WHERE id_estacion = ? ORDER BY id DESC LIMIT 1", (id_estacion,))
    fila = cursor.fetchone()
    recuperado = False
    #Solo se reabre si lo cortó una caída (no si terminó bien, por fuga o por bloqueo) y si el volumen acumulado
    #no ha bajado: si ha bajado, la estación empezó de cero y es un riego distinto
    if (fila and fila[3] in (MOTIVO_REINICIO, MOTIVO_DESCONEXION)
            and volumen_actual is not None and volumen_actual >= (fila[2] or 0)):
        id_riego, operario = fila[0], fila[1]
        # Restauramos la sesión: le quitamos el fin para que siga abierto
        cursor.execute("UPDATE riegos SET fin = NULL, motivo_fin = NULL WHERE id = ?", (id_riego,))
        # Restauramos el estado de la estación a REGANDO y le devolvemos su operario original
        cursor.execute("UPDATE estaciones SET estado = 'REGANDO', operario_actual = ? WHERE id = ?", (operario, id_estacion))
        conexion.commit()
        recuperado = True
    conexion.close()
    return recuperado

#########################################################################
# FUNCIONES DE OPERARIO
#########################################################################
def registrar_operario(id_operario, ubicacion):
     #Hacemos conexión con la base de datos, si no existe la creamos
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    #insertamos el operario, si existe simplemente modificamos los datos
    cursor.execute("INSERT OR REPLACE INTO  operarios (id, nombre) VALUES (?, ?)",
                   (id_operario, ubicacion))
    #cerramos conexión
    cursor.close()
    conexion.commit()
    conexion.close()   

def existe_operario(id_operario):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT id FROM operarios WHERE id=  ?", (id_operario,))
    resultado = cursor.fetchone()
    cursor.close()
    conexion.close()
    return resultado is not None

def asignar_operario(id_estacion, id_operario):
    #Guarda el operario en la BD cuando mandamos la petición de riego
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET operario_actual = ?, caudal = 0, volumen = 0, estado = 'SOLICITADA' WHERE id = ?", (id_operario, id_estacion))
    conexion.commit()
    conexion.close()

def obtener_operario(id_estacion):
    #Lee quién es el operario actual de una estación para poder notificarle por Kafka
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT operario_actual FROM estaciones WHERE id = ?", (id_estacion,))
    resultado = cursor.fetchone()
    conexion.close()
    
    # Devolvemos el nombre si existe, o None si la columna estaba vacía/NULL
    return resultado[0] if resultado and resultado[0] else None

#########################################################################
# FUNCIONES DE CAMBIO DE ESTADO
#########################################################################
def obtener_estado(id_estacion):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT estado FROM estaciones WHERE id = ?", (id_estacion,))
    resultado = cursor.fetchone()
    cursor.close()
    conexion.close()
    if resultado:
        return resultado[0]
    else:
        return None

def bloquear_estacion(id_estacion):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET  estado = 'PARADA', bloqueo_manual = 1, operario_actual = NULL WHERE id = ?", (id_estacion,))
    cursor.close()
    conexion.commit()
    conexion.close()

def poner_fuera_de_servicio(id_estacion):
    #PARADA pero SIN marcar bloqueo_manual: es lo que pasa al revocar la clave. Cuando la estación se autentique
    #de nuevo, registrar_estacion la deja DISPONIBLE (salvo que además la hubiera bloqueado la central)
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET  estado = 'PARADA', operario_actual = NULL WHERE id = ?", (id_estacion,))
    cursor.close()
    conexion.commit()
    conexion.close()

def desbloquear_estacion(id_estacion):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET  estado = 'DISPONIBLE', bloqueo_manual = 0, caudal = 0, volumen = 0, operario_actual = NULL WHERE id = ?", (id_estacion,))
    cursor.close()
    conexion.commit()
    conexion.close()

def cambiar_estado_riego(id_estacion):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET estado = 'REGANDO' WHERE id = ?", (id_estacion, ))
    cursor.close()
    conexion.commit()
    conexion.close()

def cambiar_estado_desconectada(id_estacion):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET  estado = 'DESCONECTADA', operario_actual = NULL, caudal = 0, volumen = 0 WHERE id = ?", (id_estacion,))
    cursor.close()
    conexion.commit()
    conexion.close()

def cambiar_estado_disponible(id_estacion):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET  estado = 'DISPONIBLE', caudal = 0, volumen = 0, operario_actual = NULL WHERE id = ?", (id_estacion,))
    cursor.close()
    conexion.commit()
    conexion.close()

def cambiar_estado_fuga(id_estacion):
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE estaciones SET  estado = 'FUGA', operario_actual = NULL WHERE id = ?", (id_estacion,))
    cursor.close()
    conexion.commit()
    conexion.close()


#########################################################################
# Autenticación de las estaciones (Release 2)
#########################################################################

#Motivos de rechazo del AUTH (ver docs/contratos.md, apartado 6.1)
AUTH_NO_REGISTRADA = "NO_REGISTRADA"
AUTH_TOKEN_INVALIDO = "TOKEN_INVALIDO"
AUTH_TOKEN_CADUCADO = "TOKEN_CADUCADO"

def comprobar_token(id_estacion, token):
    #Mira el token en la tabla credenciales, que escribe WM_Registry al dar de alta la estación.
    #Devuelve (ubicacion, None) si el token es bueno, o (None, motivo) si no lo es
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT ubicacion, hash_token, caduca FROM credenciales WHERE id_estacion = ?", (id_estacion,))
    resultado = cursor.fetchone()
    cursor.close()
    conexion.close()

    if not resultado:
        return None, AUTH_NO_REGISTRADA
    ubicacion, hash_guardado, caduca = resultado

    #En la BD solo está el hash SHA-256 del token: calculamos el del token recibido y comparamos los dos.
    #compare_digest tarda lo mismo acierte o falle, así no se puede adivinar el hash midiendo el tiempo de respuesta
    hash_recibido = hashlib.sha256(token.encode('utf-8')).hexdigest()
    if not hmac.compare_digest(hash_recibido, hash_guardado):
        return None, AUTH_TOKEN_INVALIDO
    if caduca < time.time():
        return None, AUTH_TOKEN_CADUCADO
    return ubicacion, None

def guardar_clave(id_estacion, clave):
    #Guarda la clave de cifrado nueva de la estación. Si tenía una anterior (o estaba revocada) se sustituye
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute('''INSERT INTO claves (id_estacion, clave, revocada, actualizada) VALUES (?, ?, 0, ?)
        ON CONFLICT(id_estacion) DO UPDATE SET clave = excluded.clave, revocada = 0, actualizada = excluded.actualizada''',
        (id_estacion, clave, time.time()))
    cursor.close()
    conexion.commit()
    conexion.close()

def revocar_clave(id_estacion):
    #Borra la clave de la estación y la marca como revocada. guardar_clave quita la marca en el siguiente AUTH correcto
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("UPDATE claves SET clave = NULL, revocada = 1, actualizada = ? WHERE id_estacion = ?", (time.time(), id_estacion))
    cursor.close()
    conexion.commit()
    conexion.close()

def estaciones_sin_credenciales():
    #Estaciones que Central conoce pero que ya no están en el Registry (se han dado de baja)
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT id FROM estaciones WHERE id NOT IN (SELECT id_estacion FROM credenciales)")
    resultado = [fila[0] for fila in cursor.fetchall()]
    cursor.close()
    conexion.close()
    return resultado

def borrar_estacion(id_estacion):
    #Quita la estación y su clave. El histórico de riegos se conserva
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("DELETE FROM estaciones WHERE id = ?", (id_estacion,))
    cursor.execute("DELETE FROM claves WHERE id_estacion = ?", (id_estacion,))
    cursor.close()
    conexion.commit()
    conexion.close()


#########################################################################
# Parada por clima (Release 2)
#########################################################################

def hay_alerta_clima(id_estacion):
    #La tabla clima la escribe API_Central con lo que manda WM_W
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    cursor.execute("SELECT alerta FROM clima WHERE id_estacion = ?", (id_estacion,))
    resultado = cursor.fetchone()
    cursor.close()
    conexion.close()
    return bool(resultado and resultado[0])

def situacion_clima():
    #Para cada estación: estado, si la central la bloqueó a mano, si tiene alerta de clima y si tiene la clave revocada.
    #Con esto Central decide cada segundo si tiene que pararla o activarla por el clima
    conexion = bd_compartida.conectar(ruta_bd)
    cursor = conexion.cursor()
    #LEFT JOIN: una estación sin fila en clima (WM_W aún no ha enviado nada) o en claves cuenta como 0
    cursor.execute("""SELECT e.id, e.estado, e.bloqueo_manual, COALESCE(c.alerta, 0), COALESCE(k.revocada, 0)
                      FROM estaciones e
                      LEFT JOIN clima c ON c.id_estacion = e.id
                      LEFT JOIN claves k ON k.id_estacion = e.id""")
    resultado = [{"id": fila[0], "estado": fila[1], "bloqueo_manual": bool(fila[2]),
                  "alerta": bool(fila[3]), "revocada": bool(fila[4])} for fila in cursor.fetchall()]
    cursor.close()
    conexion.close()
    return resultado
