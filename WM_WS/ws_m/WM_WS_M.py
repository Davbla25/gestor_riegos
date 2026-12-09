import socket
import ssl
import time
import common.protocol
from common import cifrado
import os
import argparse
import sys
import signal
import threading
import queue
import cliente_registry

# Códigos de colores ANSI para la consola
VERDE = "\033[92m"
ROJO = "\033[91m"
AMARILLO = "\033[93m"
AZUL = "\033[94m"
RESET = "\033[0m"

INTERVALO_SALUD = 1.5  
TIMEOUT_SALUD = 5.0     
PLAZO_ACK = 3.0        
TICK = 0.2
INTERVALO_REINTENTO = 2.0   #segundos entre intentos de conexión con la Central
PLAZO_AUTH = 8.0            #segundos que esperamos la respuesta al AUTH
INTERVALO_AVISOS = 10.0     #un aviso que se repite (error de cifrado) se muestra como mucho cada estos segundos

token_actual = None #token del registry (solo en memoria)
cola_menu = queue.Queue() #órdenes del menú para el bucle principal

#Mensajes que la Central nunca cifra (docs/contratos.md, apartados 6.1 y 6.3)
EN_CLARO = ("AUTH_OK#", "AUTH_KO#", "ERROR_CIFRADO#")

#Motivos del AUTH_KO explicados para el operario de la estación
MOTIVOS_AUTH = {
    "NO_REGISTRADA": "la estación no está dada de alta en WM_Registry",
    "TOKEN_INVALIDO": "el token no es válido (renuévalo con la opción 3)",
    "TOKEN_CADUCADO": "el token ha caducado (renuévalo con la opción 3)",
    "EN_USO": "ya hay otra estación conectada con este ID",
}

def leer_argumentos():
    p = argparse.ArgumentParser(
        prog="WM_WS_M",
        description="Monitor de una Watering Station: se registra en WM_Central y supervisa al Engine.")
    p.add_argument("--id", default=os.environ.get("STATION_ID"), type=campo,
                   help="ID único de la WS (o variable STATION_ID). Obligatorio.")
    p.add_argument("--ubicacion", default=os.environ.get("STATION_LOCATION", "Zona Centro"), type=campo,
                   help="Ubicación de la WS (o STATION_LOCATION).")
    p.add_argument("--central",
                   default=f"{os.environ.get('CENTRAL_IP', '127.0.0.1')}:{os.environ.get('CENTRAL_PORT', '5000')}",
                   type=host_puerto,
                   help="host:puerto de WM_Central (o CENTRAL_IP y CENTRAL_PORT).")
    p.add_argument("--puerto-local", default=os.environ.get("MONITOR_PORT", "5001"), type=puerto_valido,
                   help="Puerto donde escucha al Engine (o MONITOR_PORT).")
    p.add_argument("--ip-local", default=os.environ.get("MONITOR_IP", "127.0.0.1"),
                   help="IP donde escucha al Engine (o MONITOR_IP). Usa 0.0.0.0 en contenedores separados.")
    p.add_argument("--registry",default= os.environ.get("REGISTRY_URL","https://localhost:8443"),
                   help= "URL del registro" )
    p.add_argument("--registry-key",default= os.environ.get("REGISTRY_API_KEY"),
                   help= "API Key del registro" )
    p.add_argument("--ca",default= os.environ.get("CA_CERT","certs/central.crt"),
                   help= "Certificado público de la nube (o CA_CERT): valida el Registry y la Central" )
    args = p.parse_args()
    if not args.id:
        p.error("falta el ID de la estación: usa --id o la variable STATION_ID")
    return args

def puerto_valido(texto):
    try:
        valor = int(texto)
    except ValueError:
        raise argparse.ArgumentTypeError(f"'{texto}' no es un puerto")
    if not 1 <= valor <= 65535:
        raise argparse.ArgumentTypeError(f"puerto fuera de rango (1-65535): {valor}")
    return valor

def host_puerto(texto):
    host, sep, puerto = texto.rpartition(":")
    if not sep or not host:
        raise argparse.ArgumentTypeError(f"'{texto}' no tiene el formato host:puerto")
    return host, puerto_valido(puerto)

def campo(texto):
    texto = texto.strip()
    if not texto or "#" in texto:
        raise argparse.ArgumentTypeError("no puede estar vacío ni contener '#'")
    return texto

#########################################################################
# Conexión segura con la Central: TLS + autenticación
#########################################################################
def crear_contexto_tls(ca):
    #Contexto de cliente que SOLO confía en el certificado de nuestra nube (el .crt de --ca), no en cualquiera.
    #Además comprueba que la IP a la que nos conectamos está en el certificado (check_hostname va activado)
    contexto = ssl.create_default_context(cafile=ca)
    #versiones antiguas de TLS tienen fallos conocidos
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    return contexto


def conectar_central(contexto, ip, puerto):
    #Abre el socket, negocia TLS y hace el saludo ENQ/ACK. Devuelve el socket cifrado o lanza OSError
    #(ssl.SSLError y socket.timeout también son OSError)
    bruto = socket.create_connection((ip, puerto), timeout=5.0)
    #para detectar una Central que desaparece sin cerrar el socket
    common.protocol.activar_keepalive(bruto)
    try:
        #a partir de aquí todo lo que pase por el socket va cifrado con TLS: el token y la clave nunca viajan en claro
        cliente = contexto.wrap_socket(bruto, server_hostname=ip)
        cliente.send(common.protocol.ENQ)
        if common.protocol.leer_trama(cliente) != common.protocol.ACK:
            raise ConnectionError("WM_Central no ha aceptado el saludo (ENQ)")
        return cliente
    except BaseException:
        bruto.close()
        raise


def autenticar(cliente, id_estacion, token):
    #Envía AUTH con el token del Registry y espera la respuesta.
    #Devuelve (clave, None) si es correcto o (None, motivo) si la Central lo rechaza. Si se corta la conexión lanza OSError
    cliente.settimeout(PLAZO_AUTH)
    try:
        cliente.send(common.protocol.empaquetar(f"AUTH#{id_estacion}#{token}"))
        limite = time.monotonic() + PLAZO_AUTH
        while time.monotonic() < limite:
            trama = common.protocol.leer_trama(cliente)
            if trama is None:
                raise ConnectionError("WM_Central ha cerrado la conexión durante la autenticación")
            #el ACK es el acuse de nuestro AUTH: la respuesta llega después, en una trama de datos
            if trama in (common.protocol.ACK, common.protocol.NACK):
                continue
            try:
                mensaje = common.protocol.desempaquetar(trama)
            except (ValueError, IndexError):
                cliente.send(common.protocol.NACK)
                continue
            cliente.send(common.protocol.ACK)
            partes = mensaje.split('#')
            if partes[0] == "AUTH_OK" and len(partes) >= 3:
                return partes[2], None
            if partes[0] == "AUTH_KO":
                return None, partes[2] if len(partes) >= 3 else "DESCONOCIDO"
            #cualquier otra trama aquí es de antes de autenticarnos: la descartamos
        raise ConnectionError("WM_Central no ha respondido a la autenticación")
    finally:
        cliente.settimeout(TICK)


#########################################################################
# Cifrado de los mensajes con la Central (Fernet, common/cifrado.py)
#########################################################################
def preparar_para_central(mensaje, clave):
    #Con clave, todo va cifrado salvo ERROR_CIFRADO, que se manda justo cuando la clave no sirve
    if clave and not mensaje.startswith("ERROR_CIFRADO#"):
        return cifrado.cifrar(clave, mensaje)
    return mensaje


def leer_de_central(texto, clave):
    #Lo contrario: descifra lo que llega de la Central. Si la clave no coincide, cifrado lanza ClaveIncorrecta
    if not clave or texto.startswith(EN_CLARO):
        return texto
    return cifrado.descifrar(clave, texto)


def enviar_a_central(cliente, mensaje, cola, clave=None):
    paquete = common.protocol.empaquetar(preparar_para_central(mensaje, clave))
    try:
        for _ in range(3):
            cliente.send(paquete)
            limite = time.monotonic() + PLAZO_ACK
            while True:
                restante = limite - time.monotonic()
                if restante <= 0:
                    break  
                cliente.settimeout(max(restante, 0.05))
                try:
                    trama = common.protocol.leer_trama(cliente)
                except socket.timeout:
                    break
                if trama == common.protocol.ACK:
                    return True
                if trama == common.protocol.NACK:
                    print(f"{ROJO}[ALERTA] La Central rechazó la trama (NACK), reintentando...{RESET}")
                    break
                if trama is None:
                    raise ConnectionError("La Central ha cerrado la conexión")
                
                try:
                    recibido = common.protocol.desempaquetar(trama)
                except (ValueError, IndexError) as e:
                    print(f"{ROJO}[ERROR DE PROTOCOLO] Trama dañada de la Central: {e}{RESET}")
                    cliente.send(common.protocol.NACK)
                    continue
                cliente.send(common.protocol.ACK)
                cola.append(recibido)
        print(f"{ROJO}[ERROR DE RED] La Central no confirmó el mensaje tras 3 intentos{RESET}")
        return False
    finally:
        cliente.settimeout(TICK)

def leer_del_engine(conexion):
    try:
        trama = common.protocol.leer_trama(conexion)
    except socket.timeout:
        return None
    if trama is None:
        raise ConnectionError("El Engine ha cerrado la conexión")
    if trama in (common.protocol.ACK, common.protocol.NACK):
        return None
    try:
        return common.protocol.desempaquetar(trama)
    except (ValueError, IndexError) as e:
        print(f"{ROJO}[ERROR LOCAL] Trama dañada del Engine: {e}{RESET}")
        return None

def reenviar_al_engine(conexion, mensaje):
    if conexion is None:
        return False
    try:
        conexion.send(common.protocol.empaquetar(mensaje))
        return True
    except OSError:
        return False  

def manejador_sigterm(signum, frame):
    print(f"\n{AMARILLO}[CIERRE] Contenedor detenido (SIGTERM){RESET}")
    sys.exit(0)

def menu(args):
    global token_actual     #Si no se asigna como variable global aquí, crearíamos una variable nueva
    time.sleep(1)   #Para que no se mezcle con los mensajes del arranque



    while True:     
        print("\n--- MENÚ MONITOR ---")
        print(" 1. Darse de alta en WM_Registry")
        print(" 2. Autenticarse en WM_Central")
        print(" 3. Renovar token")
        print(" 4. Darse de baja en WM_Registry")
        opcion = input("Selecciona una opción: ").strip()

        if opcion == "1":
            token, error = cliente_registry.alta(args.registry, args.registry_key, args.ca, args.id, args.ubicacion)
            if error:
                    print(f"{ROJO}[REGISTRY] {error}{RESET}")
            else:
                token_actual = token
                print(f"{VERDE}[REGISTRY] Alta correcta. Token recibido{RESET}")

        elif opcion == "2":
            if token_actual is None:
                print(f"{AMARILLO}[AVISO] Primero date de alta (1) o renueva el token (3){RESET}")
            else:
                cola_menu.put("AUTENTICAR")

        elif opcion == "3":
            token, error = cliente_registry.renovar(args.registry, args.registry_key, args.ca, args.id)
            if error:
                    print(f"{ROJO}[REGISTRY] {error}{RESET}")
            else:
                token_actual = token
                print(f"{VERDE}[REGISTRY] Renovación correcta. Token recibido{RESET}")

        elif opcion == "4":
            token, error = cliente_registry.baja(args.registry, args.registry_key, args.ca, args.id)
            if error:
                    print(f"{ROJO}[REGISTRY] {error}{RESET}")
            else:
                token_actual = None
                print(f"{VERDE}[REGISTRY] Baja correcta.{RESET}")

        else:
            print(f"{ROJO}[ERROR] Opción no válida{RESET}")



def WM_WS_M(args):
    #el bucle principal también puede borrar el token (cuando la Central nos da de baja)
    global token_actual
    IP_CENTRAL, PUERTO_CENTRAL = args.central
    IP_LOCAL, PUERTO_LOCAL = args.ip_local, args.puerto_local
    ID_ESTACION, UBICACION = args.id, args.ubicacion

    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor.bind((IP_LOCAL, PUERTO_LOCAL))
    servidor.listen(1)
    servidor.setblocking(False)
    print(f"{AZUL}[INFO] Monitor escuchando al Engine en {IP_LOCAL}:{PUERTO_LOCAL}{RESET}")

    #Sin el certificado de la nube no podemos comprobar que hablamos con nuestra Central: no arrancamos
    try:
        contexto_tls = crear_contexto_tls(args.ca)
    except (OSError, ssl.SSLError) as e:
        sys.exit(f"{ROJO}[ERROR] No se puede cargar el certificado {args.ca}: {e}{RESET}")

    conexion_engine = None
    cliente = None
    central_conectada = False
    #clave de cifrado que nos da la Central en AUTH_OK (None si no estamos autenticados)
    clave = None
    #si debemos (re)conectarnos solos. Lo activa la opción 2 del menú y lo apaga un AUTH_KO:
    #con un token que no vale no tiene sentido reintentar, hay que renovarlo y volver a pulsar 2
    quiere_conectar = False
    t_reintento = 0.0
    #para mostrar cada aviso una sola vez y no llenar la pantalla en cada reintento
    aviso_central = None
    incidencia_cifrado = False
    t_aviso_engine = t_aviso_error = -INTERVALO_AVISOS
    #True mientras el Engine cifre con una clave distinta de la nuestra (para avisar cuando se recupere)
    engine_clave_distinta = False

    averia = False
    bloqueada = False
    estado_enviado = None
    cola_ordenes = []
    t_salud = t_respuesta = t_latido = 0.0
    t_desconexion = time.monotonic()

    try:
        threading.Thread(target= menu, args=(args,), daemon=True).start()
        while True:
            ahora = time.monotonic()

            # --- 0. ÓRDENES DEL MENÚ ---
            try:
                orden_menu = cola_menu.get_nowait()
            except queue.Empty:
                orden_menu = None
            if orden_menu == "AUTENTICAR":
                if central_conectada:
                    #ya hay conexión (por ejemplo, tras una revocación): nos autenticamos otra vez por ella
                    try:
                        nueva_clave, motivo = autenticar(cliente, ID_ESTACION, token_actual)
                        if motivo:
                            #tras AUTH_KO la Central cierra la conexión
                            print(f"{ROJO}[AUTENTICACIÓN] WM_Central rechaza la autenticación: {MOTIVOS_AUTH.get(motivo, motivo)}{RESET}")
                            central_conectada, clave, quiere_conectar = False, None, False
                        else:
                            clave, incidencia_cifrado = nueva_clave, False
                            print(f"{VERDE}[AUTENTICACIÓN] Autenticada de nuevo en WM_Central: clave de cifrado nueva recibida{RESET}")
                            #el Engine cifra con la misma clave lo que manda a la Central
                            reenviar_al_engine(conexion_engine, f"CLAVE#{ID_ESTACION}#{clave}")
                    except OSError as e:
                        print(f"{ROJO}[CAÍDA DE CENTRAL] Se perdió conexión con WM_Central: {e}{RESET}")
                        central_conectada, clave = False, None
                else:
                    quiere_conectar, t_reintento, aviso_central = True, 0.0, None
                    print(f"{AZUL}[INFO] Conectando con WM_Central...{RESET}")

            # --- 1. CONEXIÓN Y AUTENTICACIÓN EN LA CENTRAL ---
            #Sin token (por ejemplo, tras darnos de baja con la opción 4) no hay con qué autenticarse: lo decimos y esperamos
            if not central_conectada and quiere_conectar and not token_actual:
                print(f"{AMARILLO}[AVISO] Sin token no se puede conectar con WM_Central: date de alta (1) o renueva el token (3) y después autentícate (2){RESET}")
                quiere_conectar = False
            #Solo si hay token y nos lo han pedido (opción 2), o si se cortó una conexión que ya estaba autenticada
            if not central_conectada and quiere_conectar and token_actual and ahora >= t_reintento:
                t_reintento = ahora + INTERVALO_REINTENTO
                if cliente:
                    cliente.close()
                    cliente = None
                try:
                    cliente = conectar_central(contexto_tls, IP_CENTRAL, PUERTO_CENTRAL)
                    nueva_clave, motivo = autenticar(cliente, ID_ESTACION, token_actual)
                    if motivo:
                        print(f"{ROJO}[AUTENTICACIÓN] WM_Central rechaza la autenticación: {MOTIVOS_AUTH.get(motivo, motivo)}{RESET}")
                        quiere_conectar = False
                        cliente.close()
                        cliente = None
                    else:
                        clave, incidencia_cifrado = nueva_clave, False
                        print(f"{VERDE}[INFO] Conectada y autenticada en WM_Central: clave de cifrado recibida{RESET}")
                        reenviar_al_engine(conexion_engine, f"CLAVE#{ID_ESTACION}#{clave}")
                        central_conectada = True
                        estado_enviado = None
                        aviso_central = None
                except ssl.SSLCertVerificationError as e:
                    #el servidor no tiene nuestro certificado: puede ser otro servidor haciéndose pasar por la Central
                    if aviso_central != "TLS":
                        print(f"{ROJO}[TLS] Certificado de WM_Central no válido, conexión rechazada: {e.verify_message}{RESET}")
                        aviso_central = "TLS"
                except OSError as e:
                    if aviso_central != "RED":
                        print(f"{ROJO}[ERROR] Imposible conectar con WM_Central ({e}). Reintentando...{RESET}")
                        aviso_central = "RED"

            # --- 2. ACEPTAR ENGINE (Local) ---
            if conexion_engine is None:
                try:
                    conexion_engine, direccion = servidor.accept()
                    conexion_engine.settimeout(1.0)
                    t_respuesta = ahora
                    print(f"{VERDE}[INFO] Engine conectado desde {direccion}{RESET}")
                    #si ya estamos autenticadas, el Engine (recién arrancado) necesita la clave para hablar con la Central
                    if clave:
                        reenviar_al_engine(conexion_engine, f"CLAVE#{ID_ESTACION}#{clave}")
                    if bloqueada:
                        reenviar_al_engine(conexion_engine, "BLOQUEAR")
                except BlockingIOError:
                    pass

            # --- 3. GESTIONAR ENGINE (Local) ---
            para_central = None
            if conexion_engine is not None:
                try:
                    mensaje_engine = leer_del_engine(conexion_engine)
                    if mensaje_engine:
                        t_respuesta = ahora
                        partes = mensaje_engine.split('#')
                        
                        if partes[0] == "SALUD":
                            nueva_averia = (len(partes) < 3 or partes[2] != "OK")
                            if nueva_averia != averia:
                                averia = nueva_averia
                                if averia:
                                    print(f"{ROJO}[ALERTA LOCAL] El Engine reporta AVERÍA (Fuga){RESET}")
                                else:
                                    print(f"{VERDE}[INFO LOCAL] El Engine reporta estado OK{RESET}")
                        else:
                            #El Engine cifra con su clave lo que va a la Central: se reenvía tal cual (contratos, apartado 7)
                            para_central = mensaje_engine
                            #Solo lo desciframos para mostrarlo. Si no se puede, el Engine usa una clave distinta a la nuestra
                            texto_engine = None
                            if clave:
                                try:
                                    texto_engine = cifrado.descifrar(clave, mensaje_engine)
                                    if engine_clave_distinta:
                                        engine_clave_distinta = False
                                        print(f"{VERDE}[CIFRADO] El Engine vuelve a cifrar con la clave correcta: comunicación recuperada{RESET}")
                                except cifrado.ClaveIncorrecta:
                                    engine_clave_distinta = True
                                    if ahora - t_aviso_engine > INTERVALO_AVISOS:
                                        print(f"{ROJO}[CIFRADO] El Engine cifra con una clave distinta: WM_Central no entenderá sus mensajes{RESET}")
                                        t_aviso_engine = ahora
                            partes = texto_engine.split('#') if texto_engine else [""]
                            if partes[0] == "INICIAR_RIEGO":
                                print(f"{VERDE}[ACCIÓN LOCAL] El Engine ha iniciado el riego manualmente{RESET}")
                            elif partes[0] == "FIN_RIEGO":
                                print(f"{AZUL}[ACCIÓN LOCAL] El Engine ha detenido el riego{RESET}")
                            elif partes[0] == "METRICAS" and len(partes) >= 4:
                                print(f"{AZUL}[MÉTRICAS] Reenviando métricas: Caudal {partes[2]} L/m - Vol: {partes[3]} L{RESET}")

                    if ahora - t_salud >= INTERVALO_SALUD:
                        t_salud = ahora
                        try:
                            conexion_engine.send(common.protocol.empaquetar(f"COMPROBAR_SALUD#{ID_ESTACION}"))
                        except socket.timeout:
                            pass
                    if ahora - t_respuesta > TIMEOUT_SALUD:
                        raise ConnectionError("El Engine no responde a las comprobaciones de salud")
                except ConnectionError as e:
                    print(f"{ROJO}[ENGINE CAÍDO] {e}{RESET}")
                    conexion_engine.close()
                    conexion_engine = None
                    averia = True
                    t_desconexion = ahora

            # --- 4. COMUNICACIÓN CON CENTRAL (Solo si está conectada) ---
            if central_conectada:
                try:
                    #Sin clave (revocada) no se envía nada: la Central lo ignoraría y tampoco debe viajar en claro.
                    #El mensaje del Engine ya va cifrado, así que se reenvía sin clave (si no, se cifraría dos veces)
                    if para_central and clave:
                        if not enviar_a_central(cliente, para_central, cola_ordenes):
                            raise ConnectionError("Fallo al enviar trama a la Central")

                    if conexion_engine is None and (ahora - t_desconexion < 3.0):
                        estado = estado_enviado if estado_enviado else "OK"
                    else:
                        estado = "FUGA" if (averia or conexion_engine is None) else "OK"
                        
                    if not clave:
                        #clave revocada: no se envía nada hasta autenticarse de nuevo (opción 2 del menú)
                        pass
                    elif estado == "OK" and estado_enviado == "FUGA":
                        #En la Release 1 se mandaba REGISTRO para salir de FUGA. Ahora el REGISTRO sin token desaparece
                        #(contratos, apartado 14): nos autenticamos otra vez, que hace lo mismo en la Central y nos da clave nueva
                        print(f"{VERDE}[RECUPERACIÓN] Avería resuelta: autenticando de nuevo la estación{RESET}")
                        nueva_clave, motivo = autenticar(cliente, ID_ESTACION, token_actual)
                        if motivo:
                            print(f"{ROJO}[AUTENTICACIÓN] WM_Central rechaza la autenticación: {MOTIVOS_AUTH.get(motivo, motivo)}{RESET}")
                            quiere_conectar = False
                            raise ConnectionError("autenticación rechazada")
                        clave, incidencia_cifrado = nueva_clave, False
                        reenviar_al_engine(conexion_engine, f"CLAVE#{ID_ESTACION}#{clave}")
                        estado_enviado = "OK"
                        t_latido = ahora
                        bloqueada = False
                        reenviar_al_engine(conexion_engine, "ACTIVAR")
                    elif estado != estado_enviado:
                        print(f"{VERDE if estado == 'OK' else ROJO}[ESTADO] Engine {estado}{RESET}")
                        enviar_a_central(cliente, f"ESTADO#{ID_ESTACION}#{estado}", cola_ordenes, clave)
                        estado_enviado = estado
                        t_latido = ahora

                    if cola_ordenes:
                        mensaje = cola_ordenes.pop(0)
                    else:
                        try:
                            trama_recibida = common.protocol.leer_trama(cliente)
                            if not trama_recibida:
                                raise ConnectionError("Conexión cerrada por la Central")
                            if trama_recibida not in (common.protocol.ACK, common.protocol.NACK):
                                mensaje = common.protocol.desempaquetar(trama_recibida)
                                cliente.send(common.protocol.ACK)
                            else:
                                mensaje = None
                        except socket.timeout:
                            mensaje = None
                        except (ValueError, IndexError) as e:
                            print(f"{ROJO}[ERROR DE PROTOCOLO] Trama dañada de la Central: {e}{RESET}")
                            cliente.send(common.protocol.NACK)
                            mensaje = None

                    #todo lo que llega de la Central (también lo guardado en cola_ordenes) viene cifrado con nuestra clave
                    if mensaje:
                        try:
                            mensaje = leer_de_central(mensaje, clave)
                            if incidencia_cifrado:
                                incidencia_cifrado = False
                                print(f"{VERDE}[CIFRADO] Comunicación con WM_Central recuperada: la clave vuelve a coincidir{RESET}")
                        except cifrado.ClaveIncorrecta:
                            #la trama ha llegado bien (ya la acusamos con ACK), pero no la entendemos: se lo decimos a la Central
                            if not incidencia_cifrado:
                                incidencia_cifrado = True
                                print(f"{ROJO}[CIFRADO] Mensajes con WM_Central no comprensibles (la clave no coincide){RESET}")
                            enviar_a_central(cliente, f"ERROR_CIFRADO#{ID_ESTACION}", cola_ordenes, clave)
                            mensaje = None

                    if mensaje:
                        accion = mensaje.split('#')[0]
                        if accion == "INICIAR_RIEGO":
                            print(f"{AMARILLO}[ORDEN RECIBIDA] Iniciando riego por orden de Central{RESET}")
                            if not reenviar_al_engine(conexion_engine, "INICIAR_RIEGO"):
                                enviar_a_central(cliente, f"DENIEGA_RIEGO#{ID_ESTACION}#Engine no disponible", cola_ordenes, clave)
                        elif accion == "FIN_RIEGO":
                            print(f"{AMARILLO}[ORDEN RECIBIDA] Finalizando riego por orden de Central{RESET}")
                            if not reenviar_al_engine(conexion_engine, "FIN_RIEGO"):
                                enviar_a_central(cliente, f"FIN_RIEGO#{ID_ESTACION}", cola_ordenes, clave)
                        elif accion == "ERROR_CIFRADO":
                            #la Central no entiende lo que le mandamos (normalmente el Engine tiene otra clave).
                            #Llega con cada mensaje que falla: lo mostramos como mucho cada INTERVALO_AVISOS segundos
                            if ahora - t_aviso_error > INTERVALO_AVISOS:
                                print(f"{ROJO}[CIFRADO] WM_Central no puede descifrar nuestros mensajes: mensajes con WM_Central no comprensibles{RESET}")
                                t_aviso_error = ahora
                            #contratos, apartado 7: el Engine también lo muestra
                            reenviar_al_engine(conexion_engine, f"ERROR_CIFRADO#{ID_ESTACION}")
                        elif accion == "REVOCAR":
                            #Central ha borrado nuestra clave: fuera de servicio. La conexión sigue abierta, pero NO nos
                            #autenticamos solos: hay que hacerlo desde el menú (contratos, apartado 6.4)
                            print(f"{ROJO}[REVOCACIÓN] WM_Central ha revocado la clave de la estación: queda FUERA DE SERVICIO. "
                                  f"Autentícate de nuevo (opción 2) para recuperar el servicio{RESET}")
                            clave = None
                            reenviar_al_engine(conexion_engine, f"SIN_CLAVE#{ID_ESTACION}")
                        elif accion == "BAJA":
                            #ya no estamos en el Registry: Central nos desconecta y el token ya no vale (contratos, apartado 6.6)
                            print(f"{ROJO}[BAJA] Estación dada de baja en el sistema: WM_Central cierra la conexión{RESET}")
                            reenviar_al_engine(conexion_engine, f"SIN_CLAVE#{ID_ESTACION}")
                            token_actual, clave, quiere_conectar = None, None, False
                            central_conectada = False
                            cliente.close()
                            cliente = None
                        elif accion == "BLOQUEAR":
                            bloqueada = True
                            print(f"{AMARILLO}[ORDEN RECIBIDA] Estación FUERA DE SERVICIO por orden de la Central{RESET}")
                            reenviar_al_engine(conexion_engine, "BLOQUEAR")
                        elif accion == "ACTIVAR":
                            bloqueada = False
                            print(f"{VERDE}[ORDEN RECIBIDA] Estación ACTIVADA por orden de la Central{RESET}")
                            reenviar_al_engine(conexion_engine, "ACTIVAR")
                        else:
                            print(f"{AZUL}[CENTRAL] {mensaje}{RESET}") 

                except (ConnectionError, OSError) as e:
                    print(f"{ROJO}[CAÍDA DE CENTRAL] Se perdió conexión con WM_Central: {e}{RESET}")
                    #la clave era de esa conexión: al reconectar nos autenticaremos y la Central nos dará otra.
                    #quiere_conectar sigue igual: si la conexión estaba autenticada, reintentamos solos con el token
                    central_conectada = False
                    clave = None
                    t_reintento = ahora + INTERVALO_REINTENTO
                    
            time.sleep(0.05) 
            
    finally:
        if cliente:
            #con la clave revocada no se despide: la Central lo ignoraría y no debe ir en claro
            if central_conectada and clave:
                try:
                    print(f"{AMARILLO}[CIERRE] Avisando a la Central de la desconexión...{RESET}")
                    mensaje_despedida = f"ESTADO#{ID_ESTACION}#DESCONECTADA"
                    cliente.send(common.protocol.empaquetar(preparar_para_central(mensaje_despedida, clave)))
                    time.sleep(0.5) 
                except Exception:
                    pass
            cliente.close()
        servidor.close()

if __name__ == "__main__":
    signal.signal(signal.SIGTERM, manejador_sigterm)
    try:
        WM_WS_M(leer_argumentos())
    except KeyboardInterrupt:
        print(f"\n{AMARILLO}[CIERRE] Deteniendo el Monitor (Ctrl+C){RESET}")
        sys.exit(0)