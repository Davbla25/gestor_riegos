import socket
import threading
import time
import common.protocol
from common import cifrado
import os
import argparse
import queue # Añadido para comunicar el menú con el socket

# Códigos de colores ANSI para la consola
VERDE = "\033[92m"
ROJO = "\033[91m"
AMARILLO = "\033[93m"
AZUL = "\033[94m"
RESET = "\033[0m"

TICK = 1.0  # timeout del socket; los envíos periódicos se miden con el reloj

INTERVALO_LATIDO = 5.0   # cada cuántos segundos se manda el LATIDO cifrado a la Central
INTERVALO_AVISOS = 10.0  # un aviso que se repite (error de cifrado) se muestra como mucho cada estos segundos

ko = False  # avería simulada: se alterna desde el teclado
cola_comandos = queue.Queue() # Cola para pasar los comandos del menú al hilo principal
# Clave de cifrado de la estación: la manda el Monitor (CLAVE#id#clave) cuando se autentica en la Central.
# Es global para que también la pueda cambiar el menú (opción "Alterar la clave")
clave = None
clave_guardada = None

#######################################################
# Lectura de los argumentos
#######################################################
def leer_argumentos():
    p = argparse.ArgumentParser(
        prog="WM_WS_E",
        description="Engine de una Watering Station: controla la válvula y el caudalímetro simulados.")
    p.add_argument("--id", default=os.environ.get("STATION_ID"), type=campo,
                   help="ID de la WS (o STATION_ID). Debe coincidir con el del Monitor.")
    p.add_argument("--monitor",
                   default=f"{os.environ.get('MONITOR_IP', '127.0.0.1')}:{os.environ.get('MONITOR_PORT', '5001')}",
                   type=host_puerto,
                   help="host:puerto del Monitor (o MONITOR_IP y MONITOR_PORT).")
    p.add_argument("--broker", default=os.environ.get("KAFKA_SERVER"), type=host_puerto,
                   help="host:puerto del broker Kafka (o KAFKA_SERVER). Se acepta por la especificación; esta versión no lo usa.")
    p.add_argument("--caudal", default=os.environ.get("CAUDAL_LMIN", "5.0"), type=numero_positivo,
                   help="Caudal simulado en L/min (o CAUDAL_LMIN).")
    args = p.parse_args()
    if not args.id:
        p.error("falta el ID de la estación: usa --id o la variable STATION_ID")
    return args

#########################################################
# VALIDADORES argparse
#########################################################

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

def numero_positivo(texto):
    try:
        valor = float(texto)
    except ValueError:
        raise argparse.ArgumentTypeError(f"'{texto}' no es un número")
    if valor <= 0:
        raise argparse.ArgumentTypeError("debe ser mayor que 0")
    return valor

#########################################################
# FUNCIONES auxiliares
#########################################################

def enviar(conexion, mensaje):
    #Mensajes para el Monitor (SALUD): van en claro, la conexión con el Monitor es local
    conexion.send(common.protocol.empaquetar(mensaje))

def enviar_a_central(conexion, mensaje):
    #Mensajes para la Central: se cifran con la clave de la estación y el Monitor los reenvía tal cual.
    #Sin clave no se pueden enviar (la estación no está autenticada o le han revocado la clave)
    if clave is None:
        print(f"{AMARILLO}[CIFRADO] Sin clave de cifrado: no se puede enviar {mensaje.split('#')[0]} a WM_Central{RESET}")
        return False
    try:
        conexion.send(common.protocol.empaquetar(cifrado.cifrar(clave, mensaje)))
        return True
    except cifrado.ClaveIncorrecta as e:
        #la clave ni siquiera tiene un formato válido
        print(f"{ROJO}[CIFRADO] {e}{RESET}")
        return False

def escuchar_teclado():
    global ko, clave, clave_guardada
    time.sleep(1) # Pausa inicial para que no se pise con los logs de arranque
    while True:
        print(f"\n--- MENÚ ENGINE ({ROJO + 'KO' + RESET if ko else VERDE + 'OK' + RESET}) ---")
        print(" 1. Alternar avería simulada (Fuga)")
        print(" 2. Iniciar riego manual")
        print(" 3. Parar riego manual")
        print(" 4. Alterar la clave")
        print(" 5. Restaurar la clave")
        opcion = input("Selecciona una opción: ").strip()
        
        if opcion == "1":
            ko = not ko
            print(f"[ENGINE] Estado simulado: {ROJO + 'KO (fuga)' + RESET if ko else VERDE + 'OK' + RESET}")
        elif opcion == "2":
            cola_comandos.put("INICIAR_RIEGO")
        elif opcion == "3":
            cola_comandos.put("FIN_RIEGO")
        elif opcion == "4":
            if clave is None:
                print(f"{ROJO}[CIFRADO] No hay clave que alterar: la estación no está autenticada{RESET}")
            else:
                #solo guardamos la buena: si se pulsa 4 dos veces, la segunda no debe guardar la ya alterada
                if clave_guardada is None:
                    clave_guardada = clave
                clave = cifrado.generar_clave()
                print(f"{AMARILLO}[CIFRADO] Clave ALTERADA: WM_Central no entenderá los mensajes de esta estación{RESET}")
        elif opcion == "5":
            if clave_guardada is None:
                print(f"{ROJO}[CIFRADO] No hay clave que restaurar (no se ha alterado){RESET}")
            else:
                clave = clave_guardada
                clave_guardada = None
                print(f"{VERDE}[CIFRADO] Clave restaurada: los mensajes vuelven a ser comprensibles para WM_Central{RESET}")
        else:
            print("[ERROR] Opción no válida")

#########################################################
# Bucle principal
#########################################################
def WM_WS_E(args):
    #la clave la cambian los mensajes CLAVE y SIN_CLAVE del Monitor
    global clave, clave_guardada
    IP_LOCAL, PUERTO_LOCAL = args.monitor
    ID_ESTACION = args.id
    CAUDAL = args.caudal
    
    if args.broker:
        print("[ENGINE] Broker recibido, pero esta versión del Engine no usa Kafka")
        
    threading.Thread(target=escuchar_teclado, daemon=True).start()
    
    regando = False
    bloqueada = False
    volumen = 0.0
    t_ultimo = t_metrica = t_latido = 0.0
    t_aviso_cifrado = -INTERVALO_AVISOS
    estado_salud_anterior = None
    while True:
        cliente = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            cliente.connect((IP_LOCAL, PUERTO_LOCAL))
            cliente.settimeout(TICK)
            print("[ENGINE] Conectado al Monitor")
            
            while True:
                mensaje = None
                try:
                    trama = common.protocol.leer_trama(cliente)
                    if not trama:
                        print("[DESCONEXIÓN] El Monitor ha cerrado la conexión.")
                        break # Rompe este bucle interno, y el try finaliza para volver a conectar
                    if trama not in (common.protocol.ACK, common.protocol.NACK):
                        mensaje = common.protocol.desempaquetar(trama)
                except socket.timeout:
                    pass
                except (ValueError, IndexError) as e:
                    print(f"[ERROR DE PROTOCOLO] {e}")

                ahora = time.monotonic()

                estado_actual = "KO" if ko else "OK"
                if estado_actual != estado_salud_anterior:
                    enviar(cliente, f"SALUD#{ID_ESTACION}#{estado_actual}")
                    estado_salud_anterior = estado_actual
                
                # --- Procesar órdenes desde el Monitor ---
                if mensaje:
                    accion = mensaje.split('#')[0]
                    if accion == "COMPROBAR_SALUD":
                        enviar(cliente, f"SALUD#{ID_ESTACION}#{'KO' if ko else 'OK'}")
                    elif accion == "INICIAR_RIEGO":
                        if bloqueada:
                            enviar_a_central(cliente, f"DENIEGA_RIEGO#{ID_ESTACION}#Estación fuera de servicio")
                        elif ko:
                            enviar_a_central(cliente, f"DENIEGA_RIEGO#{ID_ESTACION}#Estación averiada")
                        else:
                            regando = True
                            volumen = 0.0
                            t_ultimo = t_metrica = ahora
                            print(f"{VERDE}[RIEGO] Válvula abierta por petición remota{RESET}")
                            enviar_a_central(cliente, f"AUTORIZA_RIEGO#{ID_ESTACION}")
                    elif accion == "FIN_RIEGO":
                        if regando:
                            volumen += CAUDAL / 60 * (ahora - t_ultimo)
                            enviar_a_central(cliente, f"METRICAS#{ID_ESTACION}#{CAUDAL}#{round(volumen, 2)}")
                            print(f"{AZUL}[RIEGO] Válvula cerrada. Total regado: {round(volumen, 2)} L{RESET}")
                        regando = False
                        enviar_a_central(cliente, f"FIN_RIEGO#{ID_ESTACION}#{round(volumen, 2)}")
                    elif accion == "CLAVE":
                        #CLAVE#id#clave: la Central nos ha autenticado (o renovado la clave tras una revocación)
                        clave = mensaje.split('#')[2]
                        #si había una clave guardada por "Alterar la clave", ya es antigua: restaurarla rompería la comunicación
                        clave_guardada = None
                        t_latido = ahora
                        print(f"{VERDE}[CIFRADO] Clave de cifrado recibida: los mensajes a WM_Central irán cifrados{RESET}")
                    elif accion == "SIN_CLAVE":
                        #clave revocada o estación dada de baja: no podemos hablar con la Central, así que no regamos
                        clave = None
                        clave_guardada = None
                        if regando:
                            volumen += CAUDAL / 60 * (ahora - t_ultimo)
                            regando = False
                            print(f"{AZUL}[RIEGO] Válvula cerrada por pérdida de la clave. Total regado: {round(volumen, 2)} L{RESET}")
                        print(f"{ROJO}[CIFRADO] Sin clave de cifrado: estación FUERA DE SERVICIO hasta que el Monitor se autentique de nuevo{RESET}")
                    elif accion == "ERROR_CIFRADO":
                        #la Central no puede descifrar lo que le mandamos: nuestra clave no es la suya
                        if ahora - t_aviso_cifrado > INTERVALO_AVISOS:
                            print(f"{ROJO}[CIFRADO] Mensajes con WM_Central no comprensibles: la clave no coincide con la de la Central{RESET}")
                            t_aviso_cifrado = ahora
                    elif accion == "BLOQUEAR":
                        regando = False
                        bloqueada = True
                        print(f"{AMARILLO}[ENGINE] FUERA DE SERVICIO{RESET}")
                    elif accion == "ACTIVAR":
                        bloqueada = False
                        print(f"{VERDE}[ENGINE] Estación activada: disponible{RESET}")

                # --- Procesar órdenes desde el teclado (Riego Manual) ---
                try:
                    comando_manual = cola_comandos.get_nowait()
                    if comando_manual == "INICIAR_RIEGO":
                        if bloqueada or ko or regando:
                            print(f"{AMARILLO}[AVISO] No se puede iniciar: estación bloqueada, en fuga o ya regando{RESET}")
                        elif clave is None:
                            print(f"{AMARILLO}[AVISO] No se puede iniciar: la estación no está autenticada en WM_Central (sin clave){RESET}")
                        else:
                            regando = True
                            volumen = 0.0
                            t_ultimo = t_metrica = ahora
                            print(f"{VERDE}[RIEGO MANUAL] Válvula abierta desde la propia estación{RESET}")
                            enviar_a_central(cliente, f"INICIAR_RIEGO#{ID_ESTACION}")
                    elif comando_manual == "FIN_RIEGO":
                        if regando:
                            volumen += CAUDAL / 60 * (ahora - t_ultimo)
                            enviar_a_central(cliente, f"METRICAS#{ID_ESTACION}#{CAUDAL}#{round(volumen, 2)}")
                            print(f"{AZUL}[RIEGO MANUAL] Válvula cerrada. Total regado: {round(volumen, 2)} L{RESET}")
                            regando = False
                            enviar_a_central(cliente, f"FIN_RIEGO#{ID_ESTACION}")
                        else:
                            print(f"{AMARILLO}[AVISO] No hay riego en curso para detener{RESET}")
                except queue.Empty:
                    pass

                # --- Envío de métricas periódicas ---
                if regando and ahora - t_metrica >= 1.0:
                    volumen += CAUDAL / 60 * (ahora - t_ultimo)
                    t_ultimo = t_metrica = ahora
                    enviar_a_central(cliente, f"METRICAS#{ID_ESTACION}#{CAUDAL}#{round(volumen, 2)}")

                # --- Latido cifrado (contratos, apartado 6.5) ---
                #Aunque no estemos regando, la Central recibe algo cifrado cada 5 s: así detecta una clave alterada
                #en cualquier momento y ve la recuperación en cuanto la clave vuelve a ser la buena
                if clave and ahora - t_latido >= INTERVALO_LATIDO:
                    t_latido = ahora
                    enviar_a_central(cliente, f"LATIDO#{ID_ESTACION}")

        except ConnectionRefusedError:
            print("[ERROR] El Monitor no está disponible. Reintentando...")
        except OSError as e:
            print(f"[ERROR] Conexión perdida con el Monitor: {e}")
        finally:
            cliente.close()
            # Reiniciar variables de estado para la reconexión
            regando = False
            bloqueada = False
            # la clave nos la volverá a dar el Monitor al reconectar (si está autenticado)
            clave = None
            clave_guardada = None
            time.sleep(2)

if __name__ == "__main__":
    WM_WS_E(leer_argumentos())