#########################################################################
# Auditoría de eventos de WM_Central y API_Central
#########################################################################

#Cada evento se guarda en dos sitios: en la tabla auditoria de la base de datos (de ahí lo lee API_Central para
#mostrarlo en el Front) y como una línea JSON en un fichero de log (queda aunque se borre la base de datos).
#Las acciones posibles están en docs/contratos.md: AUTENTICACION, REVOCACION, CAMBIO_ESTADO, FUGA, BLOQUEO...
#IMPORTANTE: en la descripción nunca se ponen tokens ni claves, solo su estado.
import os
import json
import threading
from datetime import datetime

from common import bd_compartida

#Ruta del fichero de log: variable de entorno AUDIT_LOG o, si no existe, el directorio de trabajo
RUTA_LOG = os.environ.get("AUDIT_LOG", "auditoria.log")

#Central atiende cada estación en un hilo: el cerrojo evita que dos hilos mezclen sus líneas en el fichero
cerrojo_log = threading.Lock()


def registrar_evento(quien, ip, accion, resultado, descripcion="", ruta_bd=None, ruta_log=None):
    #quien: WS_01, FO-1, CENTRAL... ip: IP de origen (o None si no se conoce)
    #resultado: "OK" o "ERROR"
    fecha = datetime.now().isoformat(timespec='seconds')

    #Un fallo al auditar no debe tirar Central: se avisa por pantalla y se sigue
    try:
        conexion = bd_compartida.conectar(ruta_bd)
        try:
            conexion.execute('''INSERT INTO auditoria (fecha, quien, ip, accion, resultado, descripcion)
                VALUES (?, ?, ?, ?, ?, ?)''', (fecha, quien, ip, accion, resultado, descripcion))
            conexion.commit()
        finally:
            conexion.close()
    except Exception as error:
        print(f"[AUDITORÍA] No se pudo guardar el evento en la base de datos: {error}")

    linea = json.dumps({"fecha": fecha, "quien": quien, "ip": ip, "accion": accion,
                        "resultado": resultado, "descripcion": descripcion}, ensure_ascii=False)
    try:
        with cerrojo_log:
            with open(ruta_log or RUTA_LOG, "a", encoding="utf-8") as fichero:
                fichero.write(linea + "\n")
    except OSError as error:
        print(f"[AUDITORÍA] No se pudo escribir en el fichero de log: {error}")
