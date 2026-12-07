#########################################################################
# Cifrado simétrico de los mensajes entre WM_Central y las estaciones
#########################################################################

#Usamos Fernet, de la librería cryptography. Es cifrado AUTENTICADO: AES-128 en modo CBC para que el mensaje
#no se pueda leer, más un HMAC-SHA256 para que cualquier cambio en el mensaje (o usar otra clave) se detecte.
#Además Fernet genera un IV aleatorio en cada mensaje y devuelve el resultado en base64, que es texto normal:
#así nunca aparece el byte ETX dentro de una trama.
from cryptography.fernet import Fernet, InvalidToken


#Excepción que lanzamos cuando un mensaje no se puede descifrar con la clave que tenemos
#(la clave del otro extremo es distinta, el mensaje se ha alterado por el camino o no está cifrado)
class ClaveIncorrecta(Exception):
    pass


def generar_clave():
    #Devuelve una clave nueva y aleatoria como texto (base64), lista para enviarla dentro de una trama
    return Fernet.generate_key().decode('ascii')


def _fernet(clave):
    #Prepara el objeto Fernet con la clave. Si la clave no tiene el formato correcto (32 bytes en base64), Fernet
    #lanza ValueError: lo tratamos igual que una clave equivocada
    try:
        return Fernet(clave.encode('ascii'))
    except (ValueError, TypeError, AttributeError, UnicodeEncodeError):
        raise ClaveIncorrecta("La clave de cifrado no tiene un formato válido") from None


def cifrar(clave, texto):
    #Recibe el mensaje en claro (str) y devuelve el mensaje cifrado (str en base64)
    return _fernet(clave).encrypt(texto.encode('utf-8')).decode('ascii')


def descifrar(clave, texto_cifrado):
    #Recibe el mensaje cifrado (str) y devuelve el mensaje en claro (str).
    #Si no se puede descifrar con esta clave lanza ClaveIncorrecta
    fernet = _fernet(clave)
    try:
        return fernet.decrypt(texto_cifrado.encode('ascii')).decode('utf-8')
    except (InvalidToken, UnicodeEncodeError, UnicodeDecodeError):
        raise ClaveIncorrecta("No se puede descifrar el mensaje: la clave no coincide o el mensaje está alterado") from None
