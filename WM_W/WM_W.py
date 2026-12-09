#########################################################################
# WM_W: oficina meteorológica (Weather Control Office)
#########################################################################
#Cada 4 s consulta en OpenWeather el clima de la ciudad de cada estación (WS) y se lo comunica a WM_Central
#a través de API_Central (PUT /clima/<id>). Si hiela (temp < 0) o llueve, marca alerta y Central para la WS;
#cuando el clima vuelve a ser bueno, la alerta se cancela y Central la restaura (docs/contratos.md, apartados 10 y 11).
#
#Qué ciudad corresponde a cada WS se guarda en ciudades.txt (una línea WS_01=Alicante). El fichero se relee en
#cada vuelta: da igual que se cambie a mano o desde el menú, se aplica en la siguiente consulta sin reiniciar nada.
import os
import sys
import time
import argparse
import threading
import requests

# Códigos de colores ANSI para la consola
VERDE = "\033[92m"
ROJO = "\033[91m"
AMARILLO = "\033[93m"
AZUL = "\033[94m"
RESET = "\033[0m"

INTERVALO = 4.0      # segundos entre consultas (lo pide el enunciado)
TIMEOUT = 3.0        # segundos que esperamos a OpenWeather y a API_Central: menos que INTERVALO
MAX_CIUDADES = 4     # plan gratuito: 60 llamadas/min -> 4 ciudades distintas cada 4 s
#weather[0].main de OpenWeather que cuentan como "llueve" (también la nieve)
CONDICIONES_ALERTA = {"Rain", "Drizzle", "Thunderstorm", "Snow"}

#Último estado conocido de cada WS. Lo escribe el bucle y lo lee el menú ("Ver estado")
estado = {}
#Líneas mal escritas del fichero que ya se han avisado (el fichero se lee cada 4 s: sin esto el aviso se repetiría)
lineas_avisadas = set()


#########################################################################
# Configuración
#########################################################################
def leer_argumentos():
    p = argparse.ArgumentParser(
        prog="WM_W",
        description="Oficina meteorológica: consulta OpenWeather y avisa a WM_Central de las alertas de clima.")
    p.add_argument("--api-central", default=os.environ.get("API_CENTRAL_URL", "http://localhost:8000"),
                   help="URL de API_Central (o API_CENTRAL_URL).")
    p.add_argument("--api-central-key", default=os.environ.get("API_CENTRAL_KEY"),
                   help="Clave X-API-Key para escribir en API_Central (o API_CENTRAL_KEY).")
    p.add_argument("--openweather-key", default=os.environ.get("OPENWEATHER_API_KEY"),
                   help="API key de OpenWeather (o OPENWEATHER_API_KEY). Mejor por variable de entorno que aquí.")
    p.add_argument("--openweather-url", default=os.environ.get("OPENWEATHER_URL",
                                                               "https://api.openweathermap.org/data/2.5/weather"),
                   help="Endpoint Current weather data de OpenWeather (o OPENWEATHER_URL).")
    p.add_argument("--ciudades", default=os.environ.get("CIUDADES", "ciudades.txt"),
                   help="Fichero con la ciudad de cada WS, una línea WS_01=Alicante (o CIUDADES).")
    args = p.parse_args()
    if not args.openweather_key:
        p.error("falta la API key de OpenWeather: variable OPENWEATHER_API_KEY o --openweather-key")
    if not args.api_central_key:
        p.error("falta la clave de API_Central: variable API_CENTRAL_KEY o --api-central-key")
    return args


#########################################################################
# Fichero de ciudades
#########################################################################
def leer_ciudades(ruta):
    #Devuelve {"WS_01": "Alicante", ...}. Las líneas vacías y las que empiezan por # se ignoran.
    #Una línea mal escrita se avisa y se salta: no debe parar la vigilancia de las demás
    ciudades = {}
    try:
        with open(ruta, encoding="utf-8") as f:
            for numero, linea in enumerate(f, 1):
                linea = linea.strip()
                if not linea or linea.startswith("#"):
                    continue
                id_ws, separador, ciudad = linea.partition("=")
                if not separador or not id_ws.strip() or not ciudad.strip():
                    if linea not in lineas_avisadas:
                        lineas_avisadas.add(linea)
                        print(f"{AMARILLO}[CIUDADES] Línea {numero} ignorada (formato WS_01=Ciudad): {linea}{RESET}")
                    continue
                ciudades[id_ws.strip()] = ciudad.strip()
    except FileNotFoundError:
        pass
    return ciudades


def guardar_ciudades(ruta, ciudades):
    #Escribe el diccionario en el fichero. Primero en uno temporal y después se renombra: así el bucle, que lo lee
    #cada 4 s, nunca encuentra el fichero a medio escribir
    temporal = ruta + ".tmp"
    with open(temporal, "w", encoding="utf-8") as f:
        f.write("# Ciudad de cada estación de riego: WS_01=Ciudad (se puede añadir el país: Alicante,ES)\n")
        for id_ws in sorted(ciudades):
            f.write(f"{id_ws}={ciudades[id_ws]}\n")
    os.replace(temporal, ruta)


#########################################################################
# OpenWeather
#########################################################################
def consultar_clima(args, ciudad):
    #Devuelve (datos, None) con {"temperatura", "condicion", "descripcion"} o (None, "mensaje de error")
    try:
        respuesta = requests.get(args.openweather_url,
                                 params={"q": ciudad, "units": "metric", "appid": args.openweather_key},
                                 timeout=TIMEOUT)
    except requests.exceptions.RequestException:
        return None, "Imposible acceder al clima. Conexión con OpenWeather no disponible."

    if respuesta.status_code == 401:
        return None, "OpenWeather rechaza la API key (no es válida o todavía no está activada)"
    if respuesta.status_code == 404:
        return None, f"OpenWeather no conoce la ciudad '{ciudad}'"
    if respuesta.status_code == 429:
        return None, "Límite de consultas de OpenWeather superado (plan gratuito: 60 por minuto)"
    if respuesta.status_code != 200:
        return None, f"Respuesta inesperada de OpenWeather (código {respuesta.status_code})"
    try:
        datos = respuesta.json()
        return {"temperatura": float(datos["main"]["temp"]),
                "condicion": datos["weather"][0]["main"],
                "descripcion": datos["weather"][0].get("description", "")}, None
    except (ValueError, KeyError, IndexError, TypeError):
        return None, "Respuesta de OpenWeather sin el formato esperado"


def hay_alerta(clima):
    #No se puede regar si hiela (temperatura bajo 0 ºC) o si llueve
    return clima["temperatura"] < 0 or clima["condicion"] in CONDICIONES_ALERTA


#########################################################################
# API_Central
#########################################################################
def notificar(args, id_ws, cuerpo):
    #PUT /clima/<id> con el clima de la WS. Devuelve None si va bien o un mensaje de error
    try:
        respuesta = requests.put(f"{args.api_central}/clima/{id_ws}", json=cuerpo,
                                 headers={"X-API-Key": args.api_central_key}, timeout=TIMEOUT)
    except requests.exceptions.RequestException:
        return "API_Central no disponible"
    if respuesta.status_code == 200:
        return None
    if respuesta.status_code == 401:
        return "API_Central rechaza la clave (API_CENTRAL_KEY incorrecta)"
    if respuesta.status_code == 404:
        return f"WM_Central no conoce la estación {id_ws}"
    return f"Respuesta inesperada de API_Central (código {respuesta.status_code})"


#########################################################################
# Bucle de vigilancia
#########################################################################
def vigilar(args):
    vigiladas = {}            #WS -> ciudad de la vuelta anterior (para detectar cambios en el fichero)
    error_openweather = {}    #ciudad -> último error mostrado (para no repetirlo cada 4 s)
    error_central = {}        #WS -> último error de API_Central mostrado
    while True:
        inicio = time.monotonic()
        ciudades = leer_ciudades(args.ciudades)

        # --- Cambios en el fichero de ciudades ---
        for id_ws, ciudad in ciudades.items():
            if vigiladas.get(id_ws) != ciudad:
                print(f"{AZUL}[CIUDADES] {id_ws} -> {ciudad}{RESET}")
        for id_ws in set(vigiladas) - set(ciudades):
            #ya no vigilamos esta WS: si tenía alerta se la quitamos, para que no se quede parada para siempre.
            #API_Central solo cambia la alerta con una lectura completa (ciudad, temperatura, condicion, alerta):
            #mandamos la última lectura buena que tuvimos, con la alerta apagada
            anterior = estado.pop(id_ws, {})
            ultimo = anterior.get("ultimo_clima")
            if anterior.get("alerta") and ultimo:
                print(f"{AZUL}[CIUDADES] {id_ws} ya no tiene ciudad: se cancela su alerta{RESET}")
                notificar(args, id_ws, {"ciudad": anterior["ciudad"], "temperatura": ultimo["temperatura"],
                                        "condicion": ultimo["condicion"], "alerta": False})
            else:
                print(f"{AZUL}[CIUDADES] {id_ws} ya no tiene ciudad: deja de vigilarse{RESET}")
        vigiladas = ciudades

        # --- Consulta a OpenWeather: una vez por ciudad, aunque la compartan varias WS ---
        distintas = sorted(set(ciudades.values()))
        if len(distintas) > MAX_CIUDADES:
            print(f"{AMARILLO}[CIUDADES] {len(distintas)} ciudades distintas: el plan gratuito solo permite "
                  f"{MAX_CIUDADES} cada {INTERVALO:.0f} s. Se consultan solo {', '.join(distintas[:MAX_CIUDADES])}{RESET}")
            distintas = distintas[:MAX_CIUDADES]
        clima_de = {}
        for ciudad in distintas:
            datos, error = consultar_clima(args, ciudad)
            clima_de[ciudad] = (datos, error)
            if error and error_openweather.get(ciudad) != error:
                print(f"{ROJO}[OPENWEATHER] {ciudad}: {error}{RESET}")
            elif not error and ciudad in error_openweather:
                print(f"{VERDE}[OPENWEATHER] {ciudad}: conexión con OpenWeather restablecida{RESET}")
            if error:
                error_openweather[ciudad] = error
            else:
                error_openweather.pop(ciudad, None)

        # --- Aviso a API_Central, WS por WS ---
        for id_ws, ciudad in ciudades.items():
            if ciudad not in clima_de:
                continue  #ciudad por encima del límite: no se ha consultado
            datos, error = clima_de[ciudad]
            anterior = estado.get(id_ws, {})
            if error:
                #Sin datos no sabemos si el clima ha mejorado: NO cancelamos una alerta vigente (no enviamos "alerta")
                cuerpo = {"ciudad": ciudad, "disponible": False, "mensaje": error}
                alerta = anterior.get("alerta", False)
            else:
                alerta = hay_alerta(datos)
                cuerpo = {"ciudad": ciudad, "temperatura": datos["temperatura"],
                          "condicion": datos["condicion"], "alerta": alerta}
                if alerta != anterior.get("alerta", False):
                    if alerta:
                        print(f"{ROJO}[ALERTA] {id_ws} ({ciudad}): {datos['temperatura']:.1f} ºC, {datos['descripcion']}. "
                              f"No se puede regar: se avisa a WM_Central{RESET}")
                    else:
                        print(f"{VERDE}[FIN ALERTA] {id_ws} ({ciudad}): {datos['temperatura']:.1f} ºC, {datos['descripcion']}. "
                              f"El clima vuelve a ser favorable{RESET}")

            #Se envía en CADA vuelta, no solo al cambiar: si API_Central estaba caída, al volver recibe el estado actual
            error_api = notificar(args, id_ws, cuerpo)
            if error_api and error_central.get(id_ws) != error_api:
                print(f"{ROJO}[API_CENTRAL] {id_ws}: {error_api}. Se reintenta cada {INTERVALO:.0f} s{RESET}")
            elif not error_api and id_ws in error_central:
                print(f"{VERDE}[API_CENTRAL] {id_ws}: comunicación con API_Central restablecida{RESET}")
            if error_api:
                error_central[id_ws] = error_api
            else:
                error_central.pop(id_ws, None)

            #ultimo_clima: la última lectura buena, aunque ahora OpenWeather falle (sirve para cancelar la alerta)
            ultimo_clima = datos if datos else anterior.get("ultimo_clima")
            estado[id_ws] = {"ciudad": ciudad, "alerta": alerta, "clima": datos, "error": error,
                             "error_api": error_api, "ultimo_clima": ultimo_clima}

        #esperamos lo que falte hasta completar los 4 s (las consultas ya han gastado parte)
        time.sleep(max(0.0, INTERVALO - (time.monotonic() - inicio)))


#########################################################################
# Menú
#########################################################################
def mostrar_estado():
    if not estado:
        print(f"{AMARILLO}Todavía no hay datos (o no hay ninguna estación en el fichero de ciudades){RESET}")
        return
    for id_ws in sorted(estado):
        e = estado[id_ws]
        if e["clima"]:
            clima = f"{e['clima']['temperatura']:5.1f} ºC  {e['clima']['descripcion']}"
        else:
            clima = f"sin datos ({e['error']})"
        aviso = f"{ROJO}ALERTA{RESET}" if e["alerta"] else f"{VERDE}OK{RESET}"
        central = f"  {ROJO}[{e['error_api']}]{RESET}" if e["error_api"] else ""
        print(f" {id_ws:8s} {e['ciudad']:15s} {clima:35s} {aviso}{central}")


def menu(args):
    time.sleep(1)  #que no se mezcle con los mensajes de arranque
    while True:
        print("\n--- MENÚ WM_W ---")
        print(" 1. Ver estado (ciudad y clima de cada estación)")
        print(" 2. Asignar o cambiar la ciudad de una estación")
        print(" 3. Quitar una estación")
        opcion = input("Selecciona una opción: ").strip()

        if opcion == "1":
            mostrar_estado()

        #Las opciones 2 y 3 solo cambian el fichero: el bucle lo relee en cada vuelta y aplica el cambio él solo
        elif opcion == "2":
            id_ws = input("ID de la estación (por ejemplo WS_01): ").strip()
            ciudad = input("Ciudad (puedes añadir el país: Alicante,ES): ").strip()
            #'=' es el separador del fichero y '#' marca los comentarios: no pueden ir dentro
            if not id_ws or not ciudad or any(c in id_ws + ciudad for c in "=#"):
                print(f"{ROJO}[ERROR] El ID y la ciudad no pueden estar vacíos ni contener '=' o '#'{RESET}")
                continue
            ciudades = leer_ciudades(args.ciudades)
            anterior = ciudades.get(id_ws)
            ciudades[id_ws] = ciudad
            guardar_ciudades(args.ciudades, ciudades)
            cambio = f"de {anterior} a {ciudad}" if anterior else f"en {ciudad}"
            print(f"{VERDE}[CIUDADES] {id_ws} {cambio}. Se aplicará en la siguiente consulta ({INTERVALO:.0f} s){RESET}")

        elif opcion == "3":
            id_ws = input("ID de la estación a quitar: ").strip()
            ciudades = leer_ciudades(args.ciudades)
            if id_ws not in ciudades:
                print(f"{AMARILLO}[AVISO] {id_ws} no está en el fichero de ciudades{RESET}")
                continue
            del ciudades[id_ws]
            guardar_ciudades(args.ciudades, ciudades)
            print(f"{VERDE}[CIUDADES] {id_ws} quitada: se cancelará su alerta en la siguiente consulta ({INTERVALO:.0f} s){RESET}")

        else:
            print(f"{ROJO}[ERROR] Opción no válida{RESET}")


#########################################################################
# Arranque
#########################################################################
if __name__ == "__main__":
    argumentos = leer_argumentos()
    if not os.path.exists(argumentos.ciudades):
        print(f"{AMARILLO}[CIUDADES] No existe {argumentos.ciudades}: se crea vacío. Añade estaciones desde el menú{RESET}")
        guardar_ciudades(argumentos.ciudades, {})
    print(f"{VERDE}[INFO] WM_W en marcha: consulta OpenWeather cada {INTERVALO:.0f} s y avisa a {argumentos.api_central}{RESET}")
    threading.Thread(target=menu, args=(argumentos,), daemon=True).start()
    try:
        vigilar(argumentos)
    except KeyboardInterrupt:
        print(f"\n{AMARILLO}[CIERRE] Deteniendo WM_W (Ctrl+C){RESET}")
        sys.exit(0)
