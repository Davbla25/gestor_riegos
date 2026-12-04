import socket

#########################################################################
# Variables de control
#########################################################################

ENQ = b'\x05' #petición conexión
ACK = b'\x06' #Acuse de recibido positivo
NACK = b'\x15' #Acuse de recibido negativo
STX = b'\x02' #Inicio trama de datos
ETX = b'\x03' #Fin trama de datos
EOT = b'\x04' #Cierre de la comunicación

########################################################################


#########################################################################
# Detección de conexiones muertas
#########################################################################

#Si el otro extremo desaparece sin cerrar el socket (se corta la red, se apaga el equipo...) no llega ningún aviso.
#Con el keepalive de TCP, cuando la conexión lleva KEEPALIVE_INACTIVIDAD segundos sin tráfico el sistema operativo
#envía una sonda cada KEEPALIVE_INTERVALO segundos, y si fallan KEEPALIVE_SONDAS seguidas da la conexión por perdida:
#la siguiente lectura del socket lanza un OSError, que tratamos igual que un cierre normal (unos 20 segundos en total)
KEEPALIVE_INACTIVIDAD = 10
KEEPALIVE_INTERVALO = 3
KEEPALIVE_SONDAS = 3

def activar_keepalive(conexion):
    conexion.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    #En Linux la opción de inactividad se llama TCP_KEEPIDLE y en macOS TCP_KEEPALIVE
    inactividad = getattr(socket, "TCP_KEEPIDLE", None) or getattr(socket, "TCP_KEEPALIVE", None)
    for opcion, valor in ((inactividad, KEEPALIVE_INACTIVIDAD),
                          (getattr(socket, "TCP_KEEPINTVL", None), KEEPALIVE_INTERVALO),
                          (getattr(socket, "TCP_KEEPCNT", None), KEEPALIVE_SONDAS)):
        if opcion is not None:
            conexion.setsockopt(socket.IPPROTO_TCP, opcion, valor)

########################################################################


#########################################################################
# Tratamiento de mensajes
#########################################################################

def calcular_lrc(datos_bytes): #función que calcula la integridad del mensaje
    lrc = 0
    for byte in datos_bytes: #aplicamos XOR a cada byte. El resultado debe ser el mismo en el origen
        lrc ^= byte
    return bytes([lrc])


def empaquetar(mensaje_string): #recibe una cadena y la transforma al formato estándar
    mensaje = mensaje_string.encode('utf-8') #transformamos en bytes
    lrc = calcular_lrc(mensaje) #calculo LRC
    return STX+mensaje+ETX+lrc #concateno hasta tener el formato deseado


def desempaquetar(trama_bytes): #recibe una trama y la decodifica, comprobando la integridad del mensaje
        if len(trama_bytes) < 4: #Compruebo que la trama tiene al menos las 4 componentes básicas de mensaje, si no error
             raise IndexError("La trama es demasiado pequeña")
        if not (trama_bytes[0:1] == STX and trama_bytes[-2:-1] == ETX): #comprobamos que la trama cumpla el formato deseado
             raise ValueError("La trama no tiene el formato estandar <STX><DATA><ETX><LRC>")
        lrc = calcular_lrc(trama_bytes[1:-2])
        if not lrc == trama_bytes[-1:]: #si el LRC no coincide se ha corrompido el mensaje por el camino
             raise ValueError("Mensaje dañado, el LRC no coincide")
        return trama_bytes[1:-2].decode('utf-8') #devolvemos un string con el mensajes

#Funcion que se usa para asegurarnos de que se leen correctamente las tramas una a una y no se solapan o fragmentan
def leer_trama(conexion):
    #leemos el primer byte
    byte = conexion.recv(1)
    #si el byte es un byte de mensaje unico lo devolvemos
    if byte == ENQ or byte == ACK or byte == NACK or byte == EOT:
        return byte
    #si empieza una cadena, entramos en un bucle para recivir solo esa cadena entera
    elif byte == STX:
        trama = b'\x02'
        #vamos añadiendo byte a byte
        while byte := conexion.recv(1):
            #si el byte es el de fin de cadena solo pedimos un byte más que será el LRC
            if byte == ETX:
                trama += byte+ conexion.recv(1)
                return trama
            trama += byte
    else:
        return None
     