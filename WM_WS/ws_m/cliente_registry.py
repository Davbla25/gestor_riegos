#########################################################################
# Cliente de WM_Registry para el Monitor
#########################################################################
#Funciones para darse de alta, renovar el token y darse de baja en WM_Registry por HTTPS.
#Todas devuelven una pareja (resultado, error):
#   - si va bien:  (resultado, None)   -> el token en alta y renovar, True en baja
#   - si falla:    (None, "mensaje")   -> un texto listo para mostrarlo en el menú
#Así quien las llama solo tiene que mirar si hay error, sin capturar excepciones
import requests

#segundos que esperamos al Registry antes de darlo por no disponible
TIMEOUT = 5


def _peticion(metodo, url, api_key, ca, datos=None):
    #Hace la petición HTTPS y traduce los fallos de red a un mensaje. Devuelve (respuesta, error)
    #metodo es requests.post, requests.put... (en Python una función se puede pasar como cualquier otro valor)
    #datos es el diccionario que se envía como JSON (solo lo usa el alta)
    try:
        respuesta = metodo(url,
                           json=datos,
                           headers={"X-API-Key": api_key},
                           #el certificado de la nube: comprobamos que hablamos con el Registry de verdad. NUNCA False
                           verify=ca,
                           #sin timeout, si el Registry se cuelga el Monitor esperaría para siempre
                           timeout=TIMEOUT)
    #SSLError va antes que ConnectionError porque es un caso particular suyo: si no, nunca llegaría aquí
    except requests.exceptions.SSLError:
        return None, "Certificado de WM_Registry no válido: conexión rechazada"
    except requests.exceptions.ConnectionError:
        return None, "WM_Registry no responde"
    except requests.exceptions.Timeout:
        return None, "WM_Registry tarda demasiado en responder"
    except OSError as e:
        #por ejemplo, si no existe el fichero del certificado
        return None, f"No se pudo contactar con WM_Registry: {e}"
    return respuesta, None


def _mensaje_error(respuesta):
    #El Registry siempre responde {"error": "..."} cuando algo va mal: usamos su mensaje
    if respuesta.status_code == 401:
        return "API key de WM_Registry incorrecta"
    try:
        return respuesta.json().get("error", f"Error {respuesta.status_code}")
    except ValueError:
        #la respuesta no era JSON (por ejemplo, otro servidor en esa dirección)
        return f"Respuesta inesperada de WM_Registry (código {respuesta.status_code})"


def alta(url, api_key, ca, id_ws, ubicacion):
    #POST /estaciones -> 201 con el token
    respuesta, error = _peticion(requests.post, f"{url}/estaciones", api_key, ca,
                                 datos={"id": id_ws, "ubicacion": ubicacion})
    if error:
        return None, error
    if respuesta.status_code == 201:
        return respuesta.json()["token"], None
    return None, _mensaje_error(respuesta)


def renovar(url, api_key, ca, id_ws):
    #PUT /estaciones/<id>/token -> 200 con un token nuevo (el anterior deja de valer)
    respuesta, error = _peticion(requests.put, f"{url}/estaciones/{id_ws}/token", api_key, ca)
    if error:
        return None, error
    if respuesta.status_code == 200:
        return respuesta.json()["token"], None
    return None, _mensaje_error(respuesta)


def baja(url, api_key, ca, id_ws):
    #DELETE /estaciones/<id> -> 204 sin cuerpo (por eso aquí no se hace .json())
    respuesta, error = _peticion(requests.delete, f"{url}/estaciones/{id_ws}", api_key, ca)
    if error:
        return None, error
    if respuesta.status_code == 204:
        return True, None
    return None, _mensaje_error(respuesta)


#########################################################################
# Prueba rápida: python cliente_registry.py (con el Registry en marcha)
#########################################################################
if __name__ == "__main__":
    import os
    URL = os.environ.get("REGISTRY_URL", "https://localhost:8443")
    CLAVE = os.environ.get("REGISTRY_API_KEY", "clave-prueba")
    CA = os.path.expanduser(os.environ.get("CA_CERT", "~/certs-prueba/servidor.crt"))

    print("alta:        ", alta(URL, CLAVE, CA, "WS_PRUEBA", "Elche"))
    print("alta repetida:", alta(URL, CLAVE, CA, "WS_PRUEBA", "Elche"))
    print("renovar:     ", renovar(URL, CLAVE, CA, "WS_PRUEBA"))
    print("baja:        ", baja(URL, CLAVE, CA, "WS_PRUEBA"))
    print("baja repetida:", baja(URL, CLAVE, CA, "WS_PRUEBA"))
