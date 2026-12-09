import sys
import os
import socket
import ssl
import threading
import common.protocol
from common import auditoria
from common import cifrado
import db_manager
from kafka import KafkaConsumer, KafkaProducer
import queue
import time
import panel

# Códigos de colores ANSI para la consola
VERDE = "\033[92m"
ROJO = "\033[91m"
AMARILLO = "\033[93m"
AZUL = "\033[94m"
RESET = "\033[0m"

#Tiempo máximo (en segundos) que esperamos el ACK en cada intento de envío
PLAZO_ACK = 1.5

#Diccionario donde iremos apuntando los buzones de las estaciones conectadas para usar en Kafka y en el menú
coleccion_buzones = {}
#Variable donde guardamos el productor de Kafka
productor_respuestas = None

#Certificado y clave privada para el TLS con las estaciones (ver scripts/generar_certificado.sh)
RUTA_CERTIFICADO = os.environ.get("TLS_CERT", "certs/central.crt")
RUTA_CLAVE_TLS = os.environ.get("TLS_KEY", "certs/central.key")
#Contexto TLS con el que se protegen las conexiones de las estaciones (None solo si se arranca con SIN_TLS=1)
contexto_tls = None

#Sesión de cada conexión autenticada, usando el propio socket como índice. Así cada hilo encuentra los datos de
#su estación sin tener que pasarlos de función en función. Se borra al cerrarse la conexión. Cada sesión guarda:
#  id: estación autenticada   clave: su clave de cifrado (None si se ha revocado)   direccion: (ip, puerto)
#  incidencia: True mientras no nos entendemos con la estación por la clave (ERROR_CIFRADO)
sesiones = {}

#Cada cuántos segundos revisa Central lo que cambian otros procesos en la BD compartida (bajas del Registry)
INTERVALO_VIGILANCIA = 1
#Estaciones a las que ya se ha mandado la orden de baja, para no repetirla mientras su hilo la ejecuta
bajas_en_curso = set()
#Lo mismo para las órdenes del clima: id de la estación -> orden encolada (PARAR_CLIMA, ACTIVAR_CLIMA o FIN_CLIMA)
clima_en_curso = {}


#Excepción que usamos cuando una estación no acusa recibo de una ORDEN (iniciar, parar, bloquear, activar).
#Hereda de ConnectionError para que el bucle de la estación la trate como una conexión perdida y salga por el finally
class EstacionInalcanzable(ConnectionError):
    pass


#Excepción que usamos cuando llega un mensaje cifrado de una estación cuya clave se ha revocado:
#no tenemos con qué descifrarlo y, además, no debemos atenderlo hasta que se autentique de nuevo
class ClaveRevocada(Exception):
    pass
#########################################################################
# TLS
#########################################################################
def crear_contexto_tls():
    #Contexto de servidor: presenta nuestro certificado y cifra toda la conexión con la estación.
    #Así el token del AUTH y la clave que le devolvemos no viajan nunca en claro
    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    #No aceptamos versiones antiguas de TLS, que tienen fallos conocidos
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    contexto.load_cert_chain(RUTA_CERTIFICADO, RUTA_CLAVE_TLS)
    return contexto


#########################################################################
# Cifrado de los mensajes con las estaciones
#########################################################################
def va_en_claro(mensaje):
    #Mensajes que nunca se cifran (docs/contratos.md, apartados 6.1 y 6.3): los de la autenticación, porque se
    #envían antes de tener clave, y ERROR_CIFRADO, porque se envía justo cuando la clave no sirve
    return mensaje.startswith(("AUTH#", "AUTH_OK#", "AUTH_KO#", "ERROR_CIFRADO#"))


def cifrar_mensaje(conexion, mensaje):
    #Si la estación ya está autenticada, ciframos con su clave. Si no (o es un mensaje que va en claro), se envía tal cual
    sesion = sesiones.get(conexion)
    if sesion and not va_en_claro(mensaje):
        if sesion["clave"] is None:
            #con la clave revocada no se le envía nada (y menos en claro) hasta que se autentique de nuevo
            raise ClaveRevocada(f"La estación {sesion['id']} tiene la clave revocada")
        return cifrado.cifrar(sesion["clave"], mensaje)
    return mensaje


def descifrar_mensaje(conexion, mensaje):
    #Lo contrario: si la estación está autenticada, desciframos con su clave.
    #Si no se puede (clave distinta o mensaje alterado) cifrado.descifrar lanza ClaveIncorrecta
    sesion = sesiones.get(conexion)
    if sesion and not va_en_claro(mensaje):
        if sesion["clave"] is None:
            raise ClaveRevocada(f"La estación {sesion['id']} tiene la clave revocada")
        mensaje = cifrado.descifrar(sesion["clave"], mensaje)
    return mensaje


def abrir_incidencia_cifrado(conexion, motivo):
    #Solo se muestra y se audita el cambio: si la incidencia ya estaba abierta no repetimos el aviso en cada mensaje
    sesion = sesiones.get(conexion)
    #con la clave revocada no hay incidencia que avisar: ya sabemos que no hay clave
    if sesion and sesion["clave"] and not sesion["incidencia"]:
        sesion["incidencia"] = True
        print(f"{ROJO}[CIFRADO] Imposible conectar con WS {sesion['id']}. Mensajes no comprensibles ({motivo}){RESET}")
        auditar(sesion["id"], sesion["direccion"], "ERROR_CIFRADO", "ERROR", f"Mensajes no comprensibles: {motivo}")


def cerrar_incidencia_cifrado(conexion):
    sesion = sesiones.get(conexion)
    if sesion and sesion["incidencia"]:
        sesion["incidencia"] = False
        print(f"{VERDE}[CIFRADO] Comunicación con WS {sesion['id']} recuperada: la clave vuelve a coincidir{RESET}")
        auditar(sesion["id"], sesion["direccion"], "ERROR_CIFRADO", "OK", "Comunicación recuperada: la clave vuelve a coincidir")


#########################################################################
# Auditoría
#########################################################################
#Guarda un evento en la auditoría. direccion es la tupla (ip, puerto) del socket, o None si la orden sale de la Central.
#Usamos la misma BD que db_manager para que los eventos estén junto al resto de datos
def auditar(quien, direccion, accion, resultado, descripcion):
    ip = direccion[0] if direccion else None
    auditoria.registrar_evento(quien, ip, accion, resultado, descripcion, ruta_bd=db_manager.ruta_bd)


#########################################################################
# Utilidades para los resúmenes de riego
#########################################################################
def formatear_duracion(segundos):
    segundos = int(segundos)
    minutos, segundos = divmod(segundos, 60)
    return f"{minutos} min {segundos} s" if minutos else f"{segundos} s"
 
 
def texto_resumen(riego):
    #riego es el diccionario que devuelve db_manager.cerrar_riego
    return f"{riego['volumen']:.1f} Litros en {formatear_duracion(riego['duracion'])}"
 
 
def volumen_del_mensaje(argumentos, posicion):
    #Devuelve el volumen que viene en el mensaje de la estación (campo opcional), o None si no viene o no es un número
    try:
        return float(argumentos[posicion])
    except (IndexError, ValueError):
        return None
 

#########################################################################
# Consumidor Kafka
#########################################################################
def iniciar_kafka(ip_kafka):
    print(f"[KAFKA] Iniciando escucha en el broker {ip_kafka}...")
    while True:
        consumidor = None
        #Nos ponemos en el canal de peticiones_operarios (los bytes los traducimos nosotros dentro del try)
        try:
            consumidor = KafkaConsumer('peticiones_operarios', bootstrap_servers=[ip_kafka])
            #bucle donde estamos escuchando las peticiones
            for mensaje in consumidor:
                #el try va DENTRO del bucle: un mensaje defectuoso no debe parar la escucha de los siguientes
                try:
                    texto_recibido = mensaje.value.decode('utf-8')
                    #El FO manda la IP de su equipo en la cabecera "ip" (por Kafka no sabemos de dónde viene el mensaje).
                    #Las cabeceras son una lista de parejas (nombre, bytes). Solo se usa para la auditoría
                    ip_operario = dict(mensaje.headers or []).get("ip", b"").decode('utf-8', errors="replace") or None
                    print(f"[KAFKA] Petición recibida: {texto_recibido}")
                    tratar_mensaje_operario(texto_recibido, ip_operario)
                except Exception as e:
                    print(f"[ERROR KAFKA] No se pudo tratar el mensaje {mensaje.value!r}: {e}")
        except Exception as e:
            print(f"[ERROR KAFKA] El consumidor de Kafka se ha detenido: {e}, reconectamos en 2s")
       #cerramos el consumidor si se ha llegado a asignar
        finally:
            try:
                if consumidor is not None:
                    consumidor.close()
            except Exception as e:
                print(f"[ERROR KAFKA] Fallo al cerrar el consumidor: {e}")
        time.sleep(2)


#########################################################################
# Bucle principal de red
#########################################################################
def WM_Central():
    #vamos a cargar las estaciones que hay guardadas en la base de datos
    estaciones = db_manager.iniciar_bd()
    if estaciones:
        print("[SISTEMA] Cargando estaciones previas:")
        #Imprimimos los datos de cada estación en la lista
        for estacion in estaciones:
            print(f" -> {estacion[0]} en {estacion[1]}  DESCONECTADA")
    else:
        print("[SISTEMA] No hay estaciones registradas aun")

    #convertimos a numeros el puerto
    puerto_escucha = int(sys.argv[1])
    ip_kafka = sys.argv[2]

    #Sin certificado no arrancamos: el enunciado exige que la comunicación con las estaciones sea segura.
    #SIN_TLS=1 solo sirve para pruebas en local, mientras el Monitor no tenga TLS
    global contexto_tls
    if os.environ.get("SIN_TLS") == "1":
        print(f"{AMARILLO}[AVISO] Arrancando SIN TLS (SIN_TLS=1): solo para pruebas en local{RESET}")
    else:
        try:
            contexto_tls = crear_contexto_tls()
        except (OSError, ssl.SSLError) as e:
            print(f"{ROJO}[ERROR] No se puede cargar el certificado TLS ({RUTA_CERTIFICADO}, {RUTA_CLAVE_TLS}): {e}{RESET}")
            print("Genéralo con scripts/generar_certificado.sh o indica su ruta con TLS_CERT y TLS_KEY")
            sys.exit(1)
        print(f"[SISTEMA] TLS activado con el certificado {RUTA_CERTIFICADO}")

    #creamos el productor de kafka para contestar a los usuarios
    global productor_respuestas
    productor_respuestas = KafkaProducer(bootstrap_servers=[ip_kafka], value_serializer=lambda m: m.encode('utf-8'), max_block_ms=5000)

    #creamos un hilo para manejar kafka y lo iniciamos
    hilo_kafka = threading.Thread(target=iniciar_kafka, args=(ip_kafka,), daemon=True)
    hilo_kafka.start()

    #hilo que revisa cada segundo la BD compartida (bajas en el Registry)
    hilo_vigilancia = threading.Thread(target=vigilar_bd, daemon=True)
    hilo_vigilancia.start()

    #Creamos un socket servidor usando AF_INET y SOCK_STREAM
    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    #Habilitamos la opción de poder reutilizar un puerto por si relanzamos varias veces la central
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    #Hacemos que el socket se enlace con todas las interfaces del pc y el puerto donde escuchar
    servidor.bind(('', puerto_escucha))  #el argumento de bind es una tupla!!!
    #ponemos el servidor a escuchar en ese puerto. Puede tener en cola 5 peticiones
    servidor.listen(5)

    # Creamos e iniciamos el hilo del menú interactivo en segundo plano que sea un Daemon (para que se corte el proceso si hacemos Ctrl+C)
    hilo_menu = threading.Thread(target=menu_central, daemon=True)
    hilo_menu.start()

    #Bucle principal del servidor donde despacha las peticiones de los clientes a diferentes hilos
    while True:
        #aceptamos la conexión
        (socket_cliente, direccion) = servidor.accept()
        #creamos un hilo para que se maneje a parte la petición y el servidor vuelva a escuchar
        hilo = threading.Thread(target=manejar_hilo, args=(socket_cliente, direccion), daemon=True)
        hilo.start()


#########################################################################
# Tratamiento del hilo
#########################################################################
def manejar_hilo(conexion, direccion):
    #creamos una cola donde kafka y el menú guardarán las órdenes para que sean enviadas a la estación conveniente
    buzon_salida = queue.Queue()
    #creamos una variable para guardar el id de la estación por si se corta la conexión
    id_estacion_actual = None
    try:
        #para enterarnos si la estación desaparece sin cerrar el socket (corte de red, equipo apagado...)
        common.protocol.activar_keepalive(conexion)
        if contexto_tls:
            #Negociación TLS. Se hace aquí, en el hilo de la estación, y no en el accept(): así un cliente lento o
            #que no habla TLS no deja bloqueadas a las demás. Damos 5 s porque por internet tarda más que un mensaje
            conexion.settimeout(5)
            try:
                conexion = contexto_tls.wrap_socket(conexion, server_side=True)
            except (ssl.SSLError, OSError) as e:
                print(f"[TLS] Conexión de {direccion} rechazada: no ha completado la negociación TLS ({e})")
                auditar(None, direccion, "ERROR", "ERROR", f"Conexión rechazada: negociación TLS fallida ({type(e).__name__})")
                return
        #vamos a establecer un tiempo limite de espera de un segundo y medio
        conexion.settimeout(1.5)
        # Leemos el primer mensaje para el saludo inicial
        trama_inicial = common.protocol.leer_trama(conexion)

        #Bloque para comprobar que seguimos el protocolo
        if trama_inicial != common.protocol.ENQ:
            # Mensaje claro por consola indicando el rechazo
            print(f"[ERROR DE PROTOCOLO] Conexión de {direccion} rechazada. Se esperaba <ENQ>, recibido: {trama_inicial}")
            #enviamos un NACK al cliente
            conexion.send(common.protocol.NACK)
            conexion.close()
            return  # Salimos de la función para matar este hilo

        #en caso de seguir el protocolo, enviamos ACK y empezamos el bucle de la conexión
        conexion.send(common.protocol.ACK)
        print(f"[NUEVA CONEXIÓN] Establecimiento exitoso con {direccion}")
        #Bucle principal donde escuchamos el socket de la estación
        while True:
            try:
                trama_recibida = common.protocol.leer_trama(conexion)
                #Si no llega información salimos del bucle (desconectamos)
                if not trama_recibida:
                    break
                # si recibimos un ACK o NACK suelto, no hacemos nada
                if trama_recibida in (common.protocol.ACK, common.protocol.NACK):
                    continue
                #desempaquetamos la trama y devolvemos ACK: la trama ha llegado bien aunque luego la clave no sirva
                mensaje_recibido = common.protocol.desempaquetar(trama_recibida)
                conexion.send(common.protocol.ACK)
                #si la estación está autenticada, el mensaje viene cifrado con su clave
                mensaje_recibido = descifrar_mensaje(conexion, mensaje_recibido)
                if mensaje_recibido.startswith("AUTH#"):
                    #el token es secreto: no se muestra por consola
                    print(f"[MENSAJE de {direccion}]: AUTH#{mensaje_recibido.split('#')[1]}#***")
                elif mensaje_recibido.startswith("LATIDO#"):
                    #llega cada 5 s: no lo mostramos para no llenar la consola
                    pass
                else:
                    print(f"[MENSAJE de {direccion}]: {mensaje_recibido}")
                #guardamos el id de la estación si manda la autenticación
                if mensaje_recibido.startswith("AUTH#"):
                    argumentos = mensaje_recibido.split('#')
                    id_estacion_actual = argumentos[1]
                tratar_mensaje_estacion(mensaje_recibido, direccion, conexion, buzon_salida)
            #Manejamos las posibles excepciones que salten
            except socket.timeout:
                #no ha llegado nada en este intervalo: seguimos esperando (si la estación ha muerto lo detecta el keepalive)
                pass
            except cifrado.ClaveIncorrecta:
                mensaje_no_comprensible(direccion, conexion, buzon_salida)
            except ClaveRevocada as e:
                print(f"{AMARILLO}[REVOCADA] Mensaje ignorado: {e}. Debe autenticarse de nuevo{RESET}")
            except (ValueError, IndexError) as e:
                print(f"[ERROR DE PROTOCOLO] {e}")
                conexion.send(common.protocol.NACK)
            except OSError as e:
                #cubre ConnectionResetError, BrokenPipeError, ConnectionAbortedError, EstacionInalcanzable
                #y la conexión muerta que detecta el keepalive
                print(f"[CONEXIÓN PERDIDA] {e}")
                break
            except Exception as e:
                #un fallo interno (por ejemplo de la BD) no debe tumbar la conexión de una estación sana
                print(f"[ERROR INTERNO] {type(e).__name__}: {e}")

            #Despachamos las órdenes que hay en el buzón (de Kafka o del menú)
            try:
                orden = buzon_salida.get_nowait()
                despachar_orden(orden, direccion, conexion, buzon_salida)
            except queue.Empty:
                pass
            except ClaveRevocada as e:
                print(f"{AMARILLO}[REVOCADA] Orden no enviada: {e}{RESET}")
            except OSError as e:
                #la estación no acusó una orden o se cortó la conexión: salimos por el finally
                print(f"[ESTACIÓN INALCANZABLE] {e}")
                break
            except Exception as e:
                print(f"[ERROR INTERNO] {type(e).__name__}: {e}")
    finally:
        try:
            print(f"[DESCONEXIÓN] El cliente {direccion} ha cerrado conexión")
            #Solo limpiamos si el buzón registrado para esa estación es el de ESTE hilo. Si la estación ya se
            #ha vuelto a registrar con otra conexión, el buzón y el estado pertenecen a la conexión nueva
            if id_estacion_actual and coleccion_buzones.get(id_estacion_actual) is buzon_salida:
                #leemos el operario ANTES de cambiar el estado: cambiar_estado_desconectada lo borra
                operario = db_manager.obtener_operario(id_estacion_actual)
                #cerramos el riego (si lo había) guardando lo que se había regado hasta el corte
                riego = db_manager.cerrar_riego(id_estacion_actual, db_manager.MOTIVO_DESCONEXION)
                db_manager.cambiar_estado_desconectada(id_estacion_actual)
                coleccion_buzones.pop(id_estacion_actual, None)
                auditar(id_estacion_actual, direccion, "CAMBIO_ESTADO", "ERROR", "Conexión perdida: pasa a DESCONECTADA")
                if operario:
                    detalle = f" Regado hasta el corte: {texto_resumen(riego)}." if riego else ""
                    notificar_operario(f"ERROR#{operario}#Se ha perdido la conexión física con la estación {id_estacion_actual}.{detalle}")
        finally:
            sesiones.pop(conexion, None)
            conexion.close()


def despachar_orden(orden, direccion, conexion, buzon):
    accion, origen, id_est = orden[0], orden[1], orden[2]
    if accion == "PETICION_RIEGO":
        pendientes = iniciar_riego(id_est, conexion, origen)
    elif accion == "PETICION_PARADA":
        pendientes = fin_riego(id_est, conexion, origen)
    elif accion == "BLOQUEAR":
        pendientes = bloquear(id_est, conexion)
    elif accion == "ACTIVAR":
        pendientes = activar(id_est, conexion)
    elif accion == "REVOCAR":
        pendientes = revocar(id_est, conexion)
    elif accion == "BAJA":
        pendientes = dar_de_baja(id_est, conexion)
    elif accion == "PARAR_CLIMA":
        pendientes = parar_por_clima(id_est, conexion)
    elif accion == "ACTIVAR_CLIMA":
        pendientes = activar_por_clima(id_est, conexion)
    elif accion == "FIN_CLIMA":
        pendientes = fin_riego_por_clima(id_est, conexion)
    else:
        print(f"[ORDEN DESCONOCIDA] {orden}")
        return
    procesar_pendientes(pendientes, direccion, conexion, buzon)


def procesar_pendientes(pendientes, direccion, conexion, buzon):
    for trama in pendientes:
        try:
            mensaje = common.protocol.desempaquetar(trama)
        except (ValueError, IndexError):
            conexion.send(common.protocol.NACK)
            continue
        conexion.send(common.protocol.ACK)
        try:
            mensaje = descifrar_mensaje(conexion, mensaje)
        except cifrado.ClaveIncorrecta:
            mensaje_no_comprensible(direccion, conexion, buzon)
            continue
        except ClaveRevocada as e:
            print(f"{AMARILLO}[REVOCADA] Mensaje ignorado: {e}. Debe autenticarse de nuevo{RESET}")
            continue
        tratar_mensaje_estacion(mensaje, direccion, conexion, buzon)


def mensaje_no_comprensible(direccion, conexion, buzon):
    #Ha llegado una trama correcta, pero no se puede descifrar con la clave de la estación.
    #Se lo decimos con ERROR_CIFRADO (va en claro, ver va_en_claro) cada vez, para que la estación también lo muestre
    abrir_incidencia_cifrado(conexion, "Central no puede descifrar los mensajes de la estación")
    pendientes = []
    comprobar_ack(conexion, f"ERROR_CIFRADO#{sesiones[conexion]['id']}", pendientes)
    procesar_pendientes(pendientes, direccion, conexion, buzon)


#########################################################################
# Tratamiento de los mensajes recibidos
#########################################################################
def tratar_mensaje_estacion(mensaje, direccion, conexion, buzon_salida):
    #separamos la información, que viene marcada entre #
    argumentos = mensaje.split('#')
    #Guardamos el comando que nos ha llegado
    accion = argumentos[0]
    #lista para guardar posibles tramas que se pierden al esperar un ACK
    lista_pendientes = []

    #Una conexión sin autenticar solo puede enviar AUTH (docs/contratos.md, apartado 6.1).
    #Así nadie puede dar de alta una estación ni mandar órdenes sin pasar por el token del Registry
    sesion = sesiones.get(conexion)
    if not sesion and accion != "AUTH":
        print(f"{ROJO}[SEGURIDAD] Mensaje de {direccion} rechazado: la estación no se ha autenticado ({accion}){RESET}")
        auditar(argumentos[1] if len(argumentos) > 1 else None, direccion, "AUTENTICACION", "ERROR",
                f"Mensaje {accion} rechazado: la estación no se ha autenticado")
        comprobar_ack(conexion, "ERROR#Estación no autenticada: envía AUTH antes que cualquier otro mensaje", lista_pendientes)
        procesar_pendientes(lista_pendientes, direccion, conexion, buzon_salida)
        return

    #Una estación autenticada solo puede hablar de sí misma: el id del mensaje debe ser el de su sesión.
    #(AUTH se deja pasar: es la propia autenticación y ya comprueba el id con el token)
    if sesion and accion != "AUTH" and (len(argumentos) < 2 or argumentos[1] != sesion["id"]):
        print(f"{ROJO}[SEGURIDAD] Mensaje de {sesion['id']} rechazado: habla en nombre de otra estación ({mensaje}){RESET}")
        auditar(sesion["id"], direccion, "ERROR", "ERROR", f"Mensaje {accion} rechazado: el id no es el de la estación autenticada")
        comprobar_ack(conexion, "ERROR#El id del mensaje no corresponde a la estación autenticada", lista_pendientes)
        procesar_pendientes(lista_pendientes, direccion, conexion, buzon_salida)
        return

    match accion:
        #Latido del Engine cada 5 s. Si ha llegado hasta aquí es que se ha descifrado bien (ya se ha acusado con ACK).
        #Solo el latido da por resuelta una incidencia de cifrado: si únicamente se ha alterado la clave del Engine, el
        #Monitor sigue teniendo la buena y sus mensajes se descifran, pero eso no significa que el Engine esté bien
        case "LATIDO":
            cerrar_incidencia_cifrado(conexion)

        #La estación no puede descifrar lo que le manda Central
        case "ERROR_CIFRADO":
            abrir_incidencia_cifrado(conexion, "la estación no puede descifrar los mensajes de Central")

        case "ESTADO":
            if argumentos[2] == "FUGA":
                #solo avisamos de la fuga si es la primera vez
                if (estado_previo := db_manager.obtener_estado(argumentos[1])) == "FUGA":
                    return

                #Leemos cómo estaban las cosas antes de la fuga
                operario_afectado = db_manager.obtener_operario(argumentos[1])

                #Cambiamos el estado a FUGA y quitamos su operario
                db_manager.cambiar_estado_fuga(argumentos[1])

                 #Cerramos el riego en curso (si lo había) guardando lo regado hasta ahora
                riego = db_manager.cerrar_riego(argumentos[1], db_manager.MOTIVO_FUGA)

                #Si la estación estaba soltando agua, le mandamos el cierre de emergencia
                if estado_previo in ["REGANDO", "SOLICITADA"]:
                    print(f"[EMERGENCIA] Cerrando válvula de {argumentos[1]} por fuga...")
                    if not comprobar_ack(conexion, f"FIN_RIEGO#{argumentos[1]}", lista_pendientes):
                        print(f"[EMERGENCIA] ¡La estación {argumentos[1]} no ha confirmado el cierre de la válvula!")

                print(f"[ALERTA] la estación {argumentos[1]} ha detectado una fuga")
                auditar(argumentos[1], direccion, "FUGA", "ERROR", f"Fuga detectada (estado previo: {estado_previo})")
                #Avisamos al operario al que le hemos cortado el riego y lanzamos la alerta general
                if operario_afectado:
                    detalle = f" Regado hasta el corte: {texto_resumen(riego)}." if riego else ""
                    notificar_operario(f"ERROR#{operario_afectado}#La estación {argumentos[1]} ha detectado una fuga y aborta el riego.{detalle}")
                notificar_operario(f"ALERTA#ALL#¡FUGA detectada en la estación {argumentos[1]}!")
            else:
                print(f"[ESTADO] la estación {argumentos[1]} se encuentra en el estado: {argumentos[2]}")

        #Autenticación con el token del Registry (sustituye al REGISTRO de la Release 1)
        case "AUTH":
            id_estacion = argumentos[1]
            token = argumentos[2]
            ubicacion, motivo = db_manager.comprobar_token(id_estacion, token)
            #si el token es bueno, comprobamos que no haya otra conexión usando ya ese id
            #(la misma conexión sí puede volver a autenticarse, por ejemplo tras una revocación)
            if not motivo and id_estacion in coleccion_buzones and coleccion_buzones[id_estacion] is not buzon_salida:
                motivo = "EN_USO"
            if motivo:
                print(f"[AUTENTICACIÓN] Rechazada la estación {id_estacion}: {motivo}")
                auditar(id_estacion, direccion, "AUTENTICACION", "ERROR", f"Autenticación rechazada: {motivo}")
                comprobar_ack(conexion, f"AUTH_KO#{id_estacion}#{motivo}", lista_pendientes)
                #levantamos un error de red para que manejar_hilo cierre la conexión
                raise ConnectionAbortedError(f"Autenticación rechazada para {id_estacion}: {motivo}")

            #clave nueva en cada autenticación: si alguien tuviera la anterior, ya no le sirve
            clave = cifrado.generar_clave()
            db_manager.guardar_clave(id_estacion, clave)
            #si había una incidencia con la clave anterior, la clave nueva la resuelve
            cerrar_incidencia_cifrado(conexion)
            #desde ahora todo lo que se envíe y reciba por esta conexión va cifrado con esta clave
            sesiones[conexion] = {"id": id_estacion, "clave": clave, "direccion": direccion, "incidencia": False}
            print(f"[AUTENTICACIÓN] Estación {id_estacion} autenticada: le enviamos su clave de cifrado")
            auditar(id_estacion, direccion, "AUTENTICACION", "OK", "Token válido: clave de cifrado nueva entregada")
            dar_de_alta(id_estacion, ubicacion, direccion, conexion, buzon_salida, lista_pendientes,
                        f"AUTH_OK#{id_estacion}#{clave}")

        #Este caso se da si se pide iniciar el riego desde la propia estación
        case "INICIAR_RIEGO":
            estado = db_manager.obtener_estado(argumentos[1])
            if estado == "DISPONIBLE":
                print(f"[INICIO_RIEGO] la estación: {argumentos[1]} nos avisa de que comienza a regar")
                db_manager.cambiar_estado_riego(argumentos[1])
                #registramos el riego (no hay operario: lo ha iniciado la propia estación)
                db_manager.abrir_riego(argumentos[1], "ESTACION")
                auditar(argumentos[1], direccion, "RIEGO_INICIO", "OK", "Riego iniciado desde la propia estación")
                if not comprobar_ack(conexion, "Inicio de riego correctamente anotado", lista_pendientes):
                    print(f"[ERROR DE CONEXIÓN] La estación {argumentos[1]} no responde")

            else:
                if not comprobar_ack(conexion, "La estación no se encuentra disponible en estos momentos", lista_pendientes):
                    print(f"[ERROR DE CONEXIÓN] La estación {argumentos[1]} no responde")
                else:
                    print(f"[INICIO_RIEGO] la estación: {argumentos[1]} no está disponible")

        case "AUTORIZA_RIEGO":
            estado = db_manager.obtener_estado(argumentos[1])
            if estado != "SOLICITADA":
                # Mensaje fuera de orden: lo descartamos para no pisar el estado actual
                print(f"[AVISO] AUTORIZA_RIEGO de {argumentos[1]} ignorado: la estación está en {estado}, no en SOLICITADA")
            else:
                db_manager.cambiar_estado_riego(argumentos[1])
                operario = db_manager.obtener_operario(argumentos[1])
                 #registramos el inicio del riego
                db_manager.abrir_riego(argumentos[1], operario)
                print(f"[RIEGO AUTORIZADO] la estación {argumentos[1]} ha iniciado con éxito")
                auditar(argumentos[1], direccion, "RIEGO_INICIO", "OK", f"Riego iniciado a petición de {operario}")
                if operario:
                    notificar_operario(f"INFO#{operario}#Riego iniciado con éxito")

        case "DENIEGA_RIEGO":
            estado = db_manager.obtener_estado(argumentos[1])
            if estado != "SOLICITADA":
                print(f"[AVISO] DENIEGA_RIEGO de {argumentos[1]} ignorado: la estación está en {estado}, no en SOLICITADA")
            else:
                id_est = argumentos[1]
                motivo = argumentos[2] if len(argumentos) > 2 else "Sin motivo especificado"
                # Leemos el operario antes de liberar la estación
                operario = db_manager.obtener_operario(id_est)
                db_manager.cambiar_estado_disponible(id_est)
                print(f"[RIEGO DENEGADO] la estación {id_est} deniega por el motivo: {motivo}")
                auditar(id_est, direccion, "RIEGO_INICIO", "ERROR", f"Riego denegado por la estación: {motivo}")
                if operario:
                    notificar_operario(f"ERROR#{operario}#No se pudo iniciar el riego, motivo: {motivo}")

        case "METRICAS":
            #Esto es por si recibimos métricas tras una caída
            if db_manager.obtener_estado(argumentos[1]) in ("DISPONIBLE", "DESCONECTADA"):
                print(f"[RECUPERACIÓN] La estación {argumentos[1]} emite métricas tras una caída. Restaurando riego...")
                if not db_manager.recuperar_estado_riego(argumentos[1], volumen_del_mensaje(argumentos, 3)):
                    #no hay ningún riego que continuar: la estación lo inició por su cuenta mientras no había conexión
                    db_manager.cambiar_estado_riego(argumentos[1])
                    db_manager.abrir_riego(argumentos[1], "ESTACION")
                auditar(argumentos[1], direccion, "RIEGO_INICIO", "OK", "Riego recuperado tras una caída")

            #Guardamos en la BD para que no se pierdan
            db_manager.actualizar_metricas(argumentos[1], argumentos[2], argumentos[3])
            db_manager.actualizar_volumen_riego(argumentos[1], argumentos[3])
            #Se lo enviamos al operario
            if operario := db_manager.obtener_operario(argumentos[1]):
                notificar_operario(f"INFO#{operario}#Métricas actuales - Caudal: {argumentos[2]} L/m, Volumen: {argumentos[3]} L")

        case "FIN_RIEGO":
            estado = db_manager.obtener_estado(argumentos[1])
            volumen_final = volumen_del_mensaje(argumentos, 2)
            if estado == "REGANDO":
                #Leemos las estadísticas y el operario ANTES de cambiar el estado (cambiar_estado_disponible los borra)
                operario = db_manager.obtener_operario(argumentos[1])
                #Cerramos el riego: de aquí salen el volumen total y la duración del resumen
                riego = db_manager.cerrar_riego(argumentos[1], db_manager.MOTIVO_NORMAL, volumen_final)
                resumen = texto_resumen(riego) if riego else f"{db_manager.obtener_volumen(argumentos[1])} Litros consumidos"
                print(f"[FIN_RIEGO] la estación: {argumentos[1]} nos avisa de que acaba de regar. Resumen: {resumen}")
                db_manager.cambiar_estado_disponible(argumentos[1])
                auditar(argumentos[1], direccion, "RIEGO_FIN", "OK", f"Riego finalizado. {resumen}")
                if operario:
                    notificar_operario(f"INFO#{operario}#Riego finalizado con éxito. Resumen: {resumen}")
                comprobar_ack(conexion, "Fin de riego correctamente anotado", lista_pendientes)
            else:
                #El riego ya estaba cerrado. Aquí NO se toca el estado: si la estación está en FUGA o PARADA debe seguir así
                ultimo_riego = db_manager.corregir_volumen_ultimo_riego(argumentos[1], volumen_final)
                #Solo avisamos al operario si el riego lo cortó una caída de la central (los demás cierres ya se le notificaron)
                if estado == "DISPONIBLE" and ultimo_riego and ultimo_riego["motivo"] == db_manager.MOTIVO_REINICIO:
                    print(f"[FIN_RIEGO] la estación {argumentos[1]} informa del final de un riego cortado por la caída de la central")
                    if operario := ultimo_riego["operario"]:
                        notificar_operario(f"INFO#{operario}#Riego finalizado (tras recuperación de la Central). Resumen: {texto_resumen(ultimo_riego)}")
                else:
                    print(f"[FIN_RIEGO] la estación: {argumentos[1]} nos avisa de que acaba de regar, pero no está regando")
                comprobar_ack(conexion, "La estación no se encuentra regando en estos momentos", lista_pendientes)
 
        case _:
            print(f"[ERROR DE MENSAJE] el mensaje: {mensaje} enviado por: {direccion}, no sigue la convención especificada")
            comprobar_ack(conexion, f"[ERROR DE MENSAJE] el mensaje: {mensaje}, no sigue la convención especificada", lista_pendientes)
    #Ahora tratamos las posibles tramas olvidadas
    procesar_pendientes(lista_pendientes, direccion, conexion, buzon_salida)


#Da de alta la estación en Central tras un AUTH correcto y le contesta con el mensaje respuesta (AUTH_OK)
def dar_de_alta(id_estacion, ubicacion, direccion, conexion, buzon_salida, lista_pendientes, respuesta):
    estado_previo = db_manager.obtener_estado(id_estacion)
    #Si se registra de nuevo con un riego abierto, el registro lo corta: lo cerramos para no perder lo regado
    #(registrar_estacion sobrescribe la fila de la estación y borraría el operario y el volumen)
    operario_previo = db_manager.obtener_operario(id_estacion)
    riego_previo = db_manager.cerrar_riego(id_estacion, db_manager.MOTIVO_INTERRUMPIDO)

    db_manager.registrar_estacion(id_estacion, ubicacion)
    print(f"[REGISTRO]: anotada la estación {id_estacion} en {ubicacion}")
    auditar(id_estacion, direccion, "CAMBIO_ESTADO", "OK", f"Registrada en {ubicacion}: pasa a {db_manager.obtener_estado(id_estacion)}")
    #Nos guardamos la cola en un diccionario para después poder acceder a ella desde Kafka y el menú
    coleccion_buzones[id_estacion] = buzon_salida
    if riego_previo and operario_previo:
        notificar_operario(f"ERROR#{operario_previo}#La estación {id_estacion} se ha vuelto a registrar y ha interrumpido el riego. Regado: {texto_resumen(riego_previo)}.")
    #si la central la había bloqueado, el registro la deja en PARADA en vez de DISPONIBLE
    bloqueada = db_manager.obtener_estado(id_estacion) == "PARADA"
    if estado_previo == "FUGA":
        situacion = "sigue Fuera de Servicio" if bloqueada else "vuelve a estar DISPONIBLE"
        notificar_operario(f"INFO#ALL#La avería en la estación {id_estacion} ha sido reparada y {situacion}.")
    comprobar_ack(conexion, respuesta, lista_pendientes)
    if bloqueada:
        #la estación puede haberse reiniciado y no recordar el bloqueo, así que se lo repetimos
        print(f"[REGISTRO] La estación {id_estacion} sigue bloqueada: le reenviamos el bloqueo")
        if not comprobar_ack(conexion, f"BLOQUEAR#{id_estacion}", lista_pendientes):
            raise EstacionInalcanzable(f"La estación {id_estacion} no acusó BLOQUEAR")


#Guarda en la auditoría una petición de un operario, con la IP que el FO manda en la cabecera de Kafka
def auditar_operario(id_operario, ip, resultado, descripcion):
    auditar(id_operario, (ip, None) if ip else None, "PETICION_OPERARIO", resultado, descripcion)


def tratar_mensaje_operario(mensaje, ip=None):
    #separamos la información, que viene marcada entre #
    argumentos = mensaje.split('#')
    #Guardamos el comando que nos ha llegado
    accion = argumentos[0]

    #Comprobamos que el mensaje tenga sentido
    if len(argumentos) < 2:
        print(f"[KAFKA ERROR] Mensaje no reconocible: {mensaje}")
        return
    if len(argumentos) < 3:
        notificar_operario(f"ERROR#{argumentos[1]}#El mensaje no tiene los argumentos suficientes")
        return

    match accion:
        case "PETICION_RIEGO":
            #primero comprobamos que el operario esté dado de alta
            if not db_manager.existe_operario(argumentos[1]):
                print(f"[PETICION DE RIEGO] El operario {argumentos[1]}, no está dado de alta, debes hacerlo antes de hacer peticiones")
                notificar_operario(f"ERROR#{argumentos[1]}#no está dado de alta, debes hacerlo antes de hacer peticiones")
                auditar_operario(argumentos[1], ip, "ERROR", f"Pide iniciar el riego en {argumentos[2]}: operario no dado de alta")
            else:
                if argumentos[2] in coleccion_buzones:
                    buzon = coleccion_buzones[argumentos[2]]
                    buzon.put(argumentos)
                    auditar_operario(argumentos[1], ip, "OK", f"Pide iniciar el riego en {argumentos[2]}")
                else:
                    notificar_operario(f"ERROR#{argumentos[1]}#La estación {argumentos[2]} no está online en estos momentos")
                    auditar_operario(argumentos[1], ip, "ERROR", f"Pide iniciar el riego en {argumentos[2]}: estación no conectada")

        case "PETICION_PARADA":
            #primero comprobamos que el operario esté dado de alta
            if not db_manager.existe_operario(argumentos[1]):
                print(f"[PETICION DE PARADA] El operario {argumentos[1]}, no está dado de alta, debes hacerlo antes de hacer peticiones")
                notificar_operario(f"ERROR#{argumentos[1]}#no está dado de alta, debes hacerlo antes de hacer peticiones")
                auditar_operario(argumentos[1], ip, "ERROR", f"Pide detener el riego en {argumentos[2]}: operario no dado de alta")
            else:
                if argumentos[2] in coleccion_buzones:
                    buzon = coleccion_buzones[argumentos[2]]
                    buzon.put(argumentos)
                    auditar_operario(argumentos[1], ip, "OK", f"Pide detener el riego en {argumentos[2]}")
                else:
                    notificar_operario(f"ERROR#{argumentos[1]}#La estación {argumentos[2]} no está online en estos momentos")
                    auditar_operario(argumentos[1], ip, "ERROR", f"Pide detener el riego en {argumentos[2]}: estación no conectada")

        case "REGISTRO_FO":
            db_manager.registrar_operario(argumentos[1], argumentos[2])
            print(f"[ALTA DE OPERARIO] El operario: {argumentos[1]} se ha dado de alta con el nombre: {argumentos[2]} ")
            notificar_operario(f"INFO#{argumentos[1]}#Se ha dado de alta con el nombre: {argumentos[2]} ")
            auditar_operario(argumentos[1], ip, "OK", f"Alta de operario con el nombre {argumentos[2]}")

        case "LISTAR_ESTACIONES":
            # 1. Comprobamos que el operario esté dado de alta
            if not db_manager.existe_operario(argumentos[1]):
                notificar_operario(f"ERROR#{argumentos[1]}#No estás dado de alta, hazlo antes de listar estaciones")
            else:
                # 2. Consultamos todas las estaciones registradas en la base de datos
                try:
                    estaciones = db_manager.listar_estaciones()
                    if not estaciones:
                        notificar_operario(f"INFO#{argumentos[1]}#No hay estaciones registradas en el sistema.")
                    else:
                        # 3. Formateamos la lista de estaciones para enviarla por Kafka
                        # Cada estación en la BD devuelve: (id_estacion, ubicacion, estado, operario, caudal, volumen)
                        lista_formateada = " / ".join([f"[{est[0]}] - Ubicación: {est[1]} - Estado: {est[2]}" for est in estaciones])
                        notificar_operario(f"INFO#{argumentos[1]}#Estaciones disponibles: {lista_formateada}")
                except Exception as e:
                    notificar_operario(f"ERROR#{argumentos[1]}#Error al recuperar las estaciones: {e}")
                    
        case _:
            print(f"[ERROR DE MENSAJE] el mensaje: {mensaje} enviado por: {argumentos[1]}, no sigue la convención especificada")
            notificar_operario(f"ERROR#{argumentos[1]}#El mensaje: {mensaje} enviado por: {argumentos[1]}, no sigue la convención especificada")
            auditar_operario(argumentos[1], ip, "ERROR", f"Petición desconocida: {accion}")


#función que vamos a usar para comprobar que el mensaje se ha enviado correctamente
def comprobar_ack(conexion, mensaje, pendientes):
    # ciframos el mensaje si la estación ya tiene clave y lo convertimos de string a byte
    paquete = common.protocol.empaquetar(cifrar_mensaje(conexion, mensaje))
    #guardamos el timeout original del socket para restaurarlo al terminar
    timeout_original = conexion.gettimeout()

    try:
        # vamos a dar 3 intentos de reenvio en caso de fallo
        for i in range(3):
            conexion.send(paquete)
            #cada intento tiene un plazo fijo: lleguen las tramas que lleguen, no esperamos más de PLAZO_ACK
            limite = time.monotonic() + PLAZO_ACK

            # Bucle interno: nos quedamos esperando el ACK hasta que se acabe el plazo.
            # Si llega otra cosa, la guardamos y seguimos esperando.
            while True:
                restante = limite - time.monotonic()
                if restante <= 0:
                    break  # Se acabó el plazo de este intento: el for reenvía
                conexion.settimeout(max(restante, 0.1))
                try:
                    respuesta = common.protocol.leer_trama(conexion)
                except socket.timeout:
                    break  # Si salta el timeout, salimos del while para que el for haga el reintento

                if respuesta == common.protocol.ACK:
                    return True

                if respuesta == common.protocol.NACK:
                    print("[ALERTA] trama rechazada (NACK), reintentando...")
                    break  # Salimos del while para que el for reintente

                if respuesta is None:
                    return False  # Se cortó la conexión abruptamente

                # Si no es ACK, ni NACK, ni None es una trama de datos
                # La guardamos en la lista y el bucle while vuelve a girar para seguir esperando nuestro ACK
                pendientes.append(respuesta)

        return False
    finally:
        conexion.settimeout(timeout_original)


#función usada para enviar mensajes por el productor de Kafka
def notificar_operario(mensaje):
    argumentos = mensaje.split('#')
    #comprobamos que el mensaje al menos tenga 2 argumentos
    if len(argumentos) < 2:
        print(f'[ERROR] El mensaje {mensaje} no tiene los argumentos suficientes')
        return
    #los avisos para CENTRAL no se publican en Kafka (ya se imprimen por consola en cada caso)
    if argumentos[1] == 'CENTRAL':
        return
    #enviamos el mensaje por el canal de respuestas
    try:
        productor_respuestas.send('respuesta_central', mensaje)
    except Exception as e:
        print(f'[ERROR] No se pudo enviar al operario el mensaje: {mensaje}. Error: {e}')


#########################################################################
# Funciones directas a la estación
#########################################################################

#Función que hace las comprobaciones necesarias para iniciar el riego
def iniciar_riego(id_estacion, conexion, id_operario=None):
    #lista donde guardamos posibles tramas perdidas al esperar un ACK
    lista_pendientes = []
    #Comprobamos que este dada de alta la estacion
    if not (estado := db_manager.obtener_estado(id_estacion)):
        print(f"[PETICION DE RIEGO] La estación {id_estacion}, no está dada de alta, debes hacerlo antes de hacer peticiones")
        if id_operario:
            notificar_operario(f"ERROR#{id_operario}#Estación no dada de alta ")
    else:
        #si la estación se encuentra disponible le mandamos la petición
        if estado == "DISPONIBLE":
            if comprobar_ack(conexion, f"INICIAR_RIEGO#{id_estacion}", lista_pendientes):
                #primero lo que cambia la BD (SOLICITADA y operario), después el aviso por Kafka
                db_manager.asignar_operario(id_estacion, id_operario)
                print(f"[PETICION DE RIEGO] Se ha enviado la petición a la estación {id_estacion}")
                if id_operario:
                    notificar_operario(f"INFO#{id_operario}#Petición enviada, esperando respuesta...")
            else:
                #la estación no acusa la orden: la damos por inalcanzable (el finally del hilo la marca DESCONECTADA)
                print(f"[ERROR DE CONEXIÓN] La estación {id_estacion}, está fuera de conexión, inténtalo más tarde")
                if id_operario:
                    notificar_operario(f"ERROR#{id_operario}#Estación fuera de conexión")
                raise EstacionInalcanzable(f"La estación {id_estacion} no acusó INICIAR_RIEGO")
        else:
            print(f"[PETICION DE RIEGO] La estación {id_estacion}, no se encuentra disponible en estos momentos")
            if id_operario:
                notificar_operario(f"ERROR#{id_operario}#Estación no disponible actualmente ")
    return lista_pendientes


#Función que detiene el riego, detecta si se pide porque hay una fuga o simplemente porque se desea detener el riego
def fin_riego(id_estacion, conexion, id_operario=None):
    #lista donde guardamos posibles tramas perdidas al esperar un ACK
    lista_pendientes = []
    #Comprobamos que este dada de alta la estacion
    if not (estado := db_manager.obtener_estado(id_estacion)):
        print(f"[PETICION DE PARADA] La estación {id_estacion}, no está dada de alta, debes hacerlo antes de hacer peticiones")
        if id_operario:
            notificar_operario(f"ERROR#{id_operario}#Estación no dada de alta ")

    else:
        if estado == "REGANDO":
            if comprobar_ack(conexion, f"FIN_RIEGO#{id_estacion}", lista_pendientes):
                print(f"[PETICION DE PARADA] Se ha enviado la petición de parada a la estación {id_estacion}")
                if id_operario:
                    notificar_operario(f"INFO#{id_operario}#Petición enviada, esperando respuesta...")
            else:
                #la estación no acusa la orden: la damos por inalcanzable
                print(f"[ERROR DE CONEXIÓN] La estación {id_estacion}, está fuera de conexión, inténtalo más tarde")
                #al salir, el finally avisará al operario que estaba regando; solo avisamos aquí a quien pidió la parada si es otro
                duenio = db_manager.obtener_operario(id_estacion)
                if id_operario and id_operario != duenio:
                    notificar_operario(f"ERROR#{id_operario}#Estación fuera de conexión")
                raise EstacionInalcanzable(f"La estación {id_estacion} no acusó FIN_RIEGO")
        elif estado == "FUGA":
            print(f"[PETICIÓN DE PARADA] La estación {id_estacion} ya se encuentra bloqueada por FUGA")
            if id_operario:
                notificar_operario(f"ERROR#{id_operario}#La estación está bloqueada por protocolo de fuga")
        else:
            print(f"[PETICIÓN DE PARADA] La estación {id_estacion}, No se encuentra regando")
            if id_operario:
                notificar_operario(f"ERROR#{id_operario}#Estación no está regando actualmente")
    return lista_pendientes


def bloquear(id_estacion, conexion):
    pendientes = []
    estado = db_manager.obtener_estado(id_estacion)
    # Si ya está parada (por el clima, por ejemplo) no hace falta avisar a la estación: solo anotamos el bloqueo
    # manual, para que siga parada cuando acabe la alerta. No miramos la alerta: puede acabar justo mientras
    # esta orden espera en el buzón, y el bloqueo pedido desde el menú debe respetarse igualmente
    if estado == "PARADA":
        db_manager.bloquear_estacion(id_estacion)
        print(f"[BLOQUEO] La estación {id_estacion} ya estaba parada: queda bloqueada hasta que la actives desde el menú")
        auditar("CENTRAL", None, "BLOQUEO", "OK", f"Estación {id_estacion} bloqueada (ya estaba parada)")
        return pendientes
    # Solo tiene sentido bloquear una estación operativa
    if estado not in ("DISPONIBLE", "REGANDO"):
        print(f"[BLOQUEO] {id_estacion} está en {estado}, no se puede bloquear")
        return pendientes

    # Leemos ANTES de bloquear: bloquear_estacion borra el operario
    operario = db_manager.obtener_operario(id_estacion)

    if comprobar_ack(conexion, f"BLOQUEAR#{id_estacion}", pendientes):
        db_manager.bloquear_estacion(id_estacion)
        #cerramos el riego (si lo había) guardando lo regado hasta el bloqueo
        riego = db_manager.cerrar_riego(id_estacion, db_manager.MOTIVO_BLOQUEO)
        print(f"[BLOQUEO] La estación {id_estacion} está fuera de servicio")
        detalle = f" Riego cortado: {texto_resumen(riego)}." if riego else ""
        auditar("CENTRAL", None, "BLOQUEO", "OK", f"Estación {id_estacion} fuera de servicio.{detalle}")
        if estado == "REGANDO" and operario:
            detalle = f" Regado: {texto_resumen(riego)}." if riego else ""
            notificar_operario(f"ERROR#{operario}#Riego interrumpido por CENTRAL (estación fuera de servicio).{detalle}")
 
    else:
        print(f"[ERROR DE CONEXIÓN] La estación {id_estacion} no responde")
        #el finally del hilo la marcará DESCONECTADA y avisará al operario si estaba regando
        raise EstacionInalcanzable(f"La estación {id_estacion} no acusó BLOQUEAR")
    return pendientes


def activar(id_estacion, conexion):
    pendientes = []
    # Solo se activa una estación bloqueada
    if db_manager.obtener_estado(id_estacion) != "PARADA":
        print(f"[ACTIVAR] La estación {id_estacion} no está bloqueada")
        return pendientes
    # Mientras dure la alerta de clima no puede regar: la activará Central sola cuando acabe
    if db_manager.hay_alerta_clima(id_estacion):
        print(f"[ACTIVAR] La estación {id_estacion} sigue con alerta de clima: se activará sola cuando acabe")
        return pendientes
    # Una estación con la clave revocada solo vuelve al servicio autenticándose de nuevo desde su menú
    sesion = sesiones.get(conexion)
    if sesion and sesion["clave"] is None:
        print(f"[ACTIVAR] La estación {id_estacion} tiene la clave revocada: debe autenticarse de nuevo")
        return pendientes

    if comprobar_ack(conexion, f"ACTIVAR#{id_estacion}", pendientes):
        db_manager.desbloquear_estacion(id_estacion)
        print(f"[ACTIVAR] La estación {id_estacion} vuelve a estar disponible")
        auditar("CENTRAL", None, "ACTIVACION", "OK", f"Estación {id_estacion} vuelve a estar DISPONIBLE")
    else:
        print(f"[ERROR DE CONEXIÓN] La estación {id_estacion} no responde")
        raise EstacionInalcanzable(f"La estación {id_estacion} no acusó ACTIVAR")
    return pendientes


def revocar(id_estacion, conexion):
    pendientes = []
    sesion = sesiones.get(conexion)
    if not sesion or sesion["clave"] is None:
        print(f"[REVOCAR] La estación {id_estacion} no tiene una clave activa (no se ha autenticado o ya está revocada)")
        return pendientes

    # Leemos ANTES de cambiar el estado: poner_fuera_de_servicio borra el operario
    estado = db_manager.obtener_estado(id_estacion)
    operario = db_manager.obtener_operario(id_estacion)

    # REVOCAR va cifrado con la clave que se va a revocar: así la estación sabe que es Central quien lo manda
    acusado = comprobar_ack(conexion, f"REVOCAR#{id_estacion}", pendientes)

    # La revocación se aplica aunque la estación no la acuse: si no, bastaría con no contestar para conservar la clave
    sesion["clave"] = None
    sesion["incidencia"] = False
    db_manager.revocar_clave(id_estacion)
    riego = db_manager.cerrar_riego(id_estacion, db_manager.MOTIVO_REVOCACION)
    db_manager.poner_fuera_de_servicio(id_estacion)
    detalle = f" Riego cortado: {texto_resumen(riego)}." if riego else ""
    print(f"[REVOCAR] Clave de la estación {id_estacion} revocada: queda fuera de servicio hasta que se autentique de nuevo")
    auditar("CENTRAL", None, "REVOCACION", "OK", f"Clave de la estación {id_estacion} revocada: fuera de servicio.{detalle}")
    if estado == "REGANDO" and operario:
        notificar_operario(f"ERROR#{operario}#Riego interrumpido por CENTRAL: clave de la estación {id_estacion} revocada.{detalle}")

    if not acusado:
        print(f"[ERROR DE CONEXIÓN] La estación {id_estacion} no responde")
        raise EstacionInalcanzable(f"La estación {id_estacion} no acusó REVOCAR")
    return pendientes


#########################################################################
# Parada por clima
#########################################################################
#Se ejecutan en el hilo de la estación (las encola comprobar_clima). Volvemos a mirar la situación porque desde
#que se encoló la orden puede haber cambiado (un operario ha pedido riego, la central la ha bloqueado...)
def parar_por_clima(id_estacion, conexion):
    pendientes = []
    clima_en_curso.pop(id_estacion, None)
    if db_manager.obtener_estado(id_estacion) != "DISPONIBLE" or not db_manager.hay_alerta_clima(id_estacion):
        return pendientes
    if comprobar_ack(conexion, f"BLOQUEAR#{id_estacion}", pendientes):
        #PARADA sin marcar bloqueo_manual: así sabremos que la paró el clima y que podemos activarla al acabar
        db_manager.poner_fuera_de_servicio(id_estacion)
        print(f"{AMARILLO}[CLIMA] La estación {id_estacion} queda fuera de servicio por alerta de clima{RESET}")
        auditar("CENTRAL", None, "BLOQUEO", "OK", f"Estación {id_estacion} fuera de servicio por alerta de clima")
        notificar_operario(f"INFO#ALL#La estación {id_estacion} queda fuera de servicio por alerta de clima.")
    else:
        print(f"[ERROR DE CONEXIÓN] La estación {id_estacion} no responde")
        raise EstacionInalcanzable(f"La estación {id_estacion} no acusó BLOQUEAR")
    return pendientes


def activar_por_clima(id_estacion, conexion):
    pendientes = []
    clima_en_curso.pop(id_estacion, None)
    situacion = next((x for x in db_manager.situacion_clima() if x["id"] == id_estacion), None)
    if (not situacion or situacion["estado"] != "PARADA" or situacion["alerta"]
            or situacion["bloqueo_manual"] or situacion["revocada"]):
        return pendientes
    if comprobar_ack(conexion, f"ACTIVAR#{id_estacion}", pendientes):
        db_manager.cambiar_estado_disponible(id_estacion)
        print(f"{VERDE}[CLIMA] Fin de la alerta: la estación {id_estacion} vuelve a estar disponible{RESET}")
        auditar("CENTRAL", None, "ACTIVACION", "OK", f"Estación {id_estacion} vuelve a estar DISPONIBLE: fin de la alerta de clima")
        notificar_operario(f"INFO#ALL#Fin de la alerta de clima: la estación {id_estacion} vuelve a estar disponible.")
    else:
        print(f"[ERROR DE CONEXIÓN] La estación {id_estacion} no responde")
        raise EstacionInalcanzable(f"La estación {id_estacion} no acusó ACTIVAR")
    return pendientes


def fin_riego_por_clima(id_estacion, conexion):
    #El riego termina con normalidad: le pedimos FIN_RIEGO y, cuando la estación conteste con su FIN_RIEGO, el riego
    #se cierra como NORMAL y el operario recibe su resumen (case "FIN_RIEGO" de tratar_mensaje_estacion).
    #En la siguiente vuelta la estación ya está DISPONIBLE con alerta, y comprobar_clima la para.
    #No la quitamos de clima_en_curso: hasta que deje de regar no hay que repetirle la orden (ver comprobar_clima)
    pendientes = []
    if db_manager.obtener_estado(id_estacion) != "REGANDO" or not db_manager.hay_alerta_clima(id_estacion):
        clima_en_curso.pop(id_estacion, None)
        return pendientes
    operario = db_manager.obtener_operario(id_estacion)
    if comprobar_ack(conexion, f"FIN_RIEGO#{id_estacion}", pendientes):
        print(f"{AMARILLO}[CLIMA] Alerta de clima en la estación {id_estacion}: se finaliza su riego{RESET}")
        auditar("CENTRAL", None, "RIEGO_FIN", "OK", f"Se pide a la estación {id_estacion} terminar el riego por alerta de clima")
        if operario:
            notificar_operario(f"INFO#{operario}#Alerta de clima en la estación {id_estacion}: se finaliza el riego.")
    else:
        print(f"[ERROR DE CONEXIÓN] La estación {id_estacion} no responde")
        raise EstacionInalcanzable(f"La estación {id_estacion} no acusó FIN_RIEGO")
    return pendientes


#Se ejecuta en el hilo de la estación cuando el Registry la ha dado de baja estando conectada
def dar_de_baja(id_estacion, conexion):
    pendientes = []
    # Leemos ANTES de borrarla
    estado = db_manager.obtener_estado(id_estacion)
    operario = db_manager.obtener_operario(id_estacion)
    riego = db_manager.cerrar_riego(id_estacion, db_manager.MOTIVO_BAJA)

    # Le avisamos cifrado (si tiene la clave revocada no hay con qué: solo se cierra la conexión)
    sesion = sesiones.get(conexion)
    if sesion and sesion["clave"]:
        comprobar_ack(conexion, f"BAJA#{id_estacion}", pendientes)

    db_manager.borrar_estacion(id_estacion)
    # La quitamos de las conectadas ANTES de cerrar: así el finally de manejar_hilo no la intenta marcar DESCONECTADA
    coleccion_buzones.pop(id_estacion, None)
    bajas_en_curso.discard(id_estacion)
    detalle = f" Riego cortado: {texto_resumen(riego)}." if riego else ""
    print(f"[BAJA] La estación {id_estacion} se ha dado de baja en el Registry: se desconecta y se borra.{detalle}")
    auditar("CENTRAL", None, "BAJA", "OK", f"Estación {id_estacion} dada de baja en el Registry: desconectada y borrada.{detalle}")
    if estado == "REGANDO" and operario:
        notificar_operario(f"ERROR#{operario}#Riego interrumpido: la estación {id_estacion} se ha dado de baja.{detalle}")
    # Error de red a propósito: manejar_hilo sale del bucle y cierra la conexión
    raise ConnectionAbortedError(f"Estación {id_estacion} dada de baja")


#########################################################################
# Vigilancia de la base de datos compartida
#########################################################################
def vigilar_bd():
    #El Registry y API_Central son otros procesos: lo que cambian en la BD no nos llega por ningún mensaje,
    #así que lo revisamos cada segundo
    while True:
        try:
            comprobar_bajas()
            comprobar_clima()
        except Exception as e:
            #un fallo puntual (BD ocupada...) no debe parar la vigilancia
            print(f"[ERROR INTERNO] Vigilancia de la BD: {type(e).__name__}: {e}")
        time.sleep(INTERVALO_VIGILANCIA)


def comprobar_bajas():
    for id_estacion in db_manager.estaciones_sin_credenciales():
        buzon = coleccion_buzones.get(id_estacion)
        if buzon:
            #conectada: el socket es de su hilo, así que le dejamos la orden en el buzón (una sola vez)
            if id_estacion not in bajas_en_curso:
                bajas_en_curso.add(id_estacion)
                buzon.put(("BAJA", "CENTRAL", id_estacion))
        else:
            #no conectada: basta con borrarla de la BD (y olvidar una orden de baja que no llegó a ejecutarse)
            bajas_en_curso.discard(id_estacion)
            db_manager.borrar_estacion(id_estacion)
            print(f"[BAJA] La estación {id_estacion} (no conectada) se ha dado de baja en el Registry: se borra")
            auditar("CENTRAL", None, "BAJA", "OK", f"Estación {id_estacion} dada de baja en el Registry (no estaba conectada): borrada")


def comprobar_clima():
    #No recordamos qué estaciones paró el clima: lo deducimos cada vez de la BD. Así, si Central se reinicia,
    #en la primera vuelta vuelve a dejar cada estación como le toca según la alerta vigente
    for estacion in db_manager.situacion_clima():
        id_estacion = estacion["id"]
        buzon = coleccion_buzones.get(id_estacion)
        if not buzon:
            #no conectada: cuando se autentique, registrar_estacion ya tendrá en cuenta la alerta
            clima_en_curso.pop(id_estacion, None)
            continue
        if clima_en_curso.get(id_estacion) == "FIN_CLIMA" and estacion["estado"] != "REGANDO":
            #ya ha terminado el riego que le mandamos acabar: podemos darle la orden siguiente
            clima_en_curso.pop(id_estacion, None)
        if id_estacion in clima_en_curso:
            continue
        if estacion["alerta"] and estacion["estado"] == "DISPONIBLE":
            orden = "PARAR_CLIMA"
        elif estacion["alerta"] and estacion["estado"] == "REGANDO":
            orden = "FIN_CLIMA"
        elif (not estacion["alerta"] and estacion["estado"] == "PARADA"
              and not estacion["bloqueo_manual"] and not estacion["revocada"]):
            #parada sin bloqueo manual ni clave revocada: solo la pudo parar el clima
            orden = "ACTIVAR_CLIMA"
        else:
            continue
        clima_en_curso[id_estacion] = orden
        buzon.put((orden, "CENTRAL", id_estacion))


#########################################################################
# Menú interactivo de la Central
#########################################################################

#Orden de menú -> acción que entiende despachar_orden
ACCIONES_MENU = {
    "2": "PETICION_RIEGO",
    "3": "PETICION_PARADA",
    "4": "BLOQUEAR",
    "5": "ACTIVAR",
    "6": "REVOCAR",
}


def orden_menu(accion, id_estacion):
    #'*' significa "todas las estaciones conectadas"
    if id_estacion == "*":
        #list para que los hilos de las estaciones pueden añadir o quitar buzones mientras recorremos sin petar
        destinos = list(coleccion_buzones.items())
        if not destinos:
            print(f"{AMARILLO}[AVISO]{RESET} No hay estaciones conectadas.")
            return
        for id, buzon in destinos:
            buzon.put((accion, "CENTRAL", id))
        print(f"{VERDE}[OK]{RESET} Orden {accion} enviada a {len(destinos)} estación(es) conectada(s)")
    else:
        buzon = coleccion_buzones.get(id_estacion)
        if buzon is None:
            print(f"{ROJO}[ERROR]{RESET} La estación {id_estacion} no está conectada.")
            return
        buzon.put((accion, "CENTRAL", id_estacion))
        print(f"{VERDE}[OK]{RESET} Orden {accion} enviada a {id_estacion}")

def menu_central():
    # Pausa inicial para no solaparse con los mensajes de arranque del servidor
    time.sleep(1.5)

    while True:
        print("\n========================================")
        print("         PANEL DE CONTROL CENTRAL       ")
        print("========================================")
        print("1. Panel de estaciones en vivo")
        print("2. Iniciar riego       (ID de estación, o * para todas)")
        print("3. Detener riego       (ID de estación, o * para todas)")
        print("4. Bloquear estación   (ID de estación, o * para todas)")
        print("5. Activar estación    (ID de estación, o * para todas)")
        print("6. Revocar clave       (ID de estación, o * para todas)")
        print("========================================")

        opcion = input("Selecciona una opción:\n").strip()

        match opcion:
            case "1":
                panel.mostrar_panel()
                
            case "2" | "3" | "4" | "5" | "6":
                id_estacion = input("ID de la estación (* = todas las conectadas): ").strip()
                orden_menu(ACCIONES_MENU[opcion], id_estacion)

            case _:
                print(f"{ROJO}[ERROR]{RESET} Opción no válida. Inténtalo de nuevo.")


if __name__ == "__main__":
    WM_Central()