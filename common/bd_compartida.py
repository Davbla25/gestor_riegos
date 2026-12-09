#########################################################################
# Base de datos compartida entre WM_Central, WM_Registry y API_Central
#########################################################################

#Los tres módulos son procesos (contenedores) distintos que usan el mismo fichero SQLite, montado en un volumen.
#Todos deben conectarse con conectar() y crear las tablas con crear_tablas_compartidas(), para usar el mismo esquema.
#Las crea el primero que arranca, sea cual sea: ninguno depende de que otro haya arrancado antes.
#Cada tabla tiene un único módulo que escribe en ella (ver docs/contratos.md); los demás solo leen.
import os
import sqlite3

#Ruta del fichero de la base de datos: variable de entorno DB_PATH o, si no existe, el directorio de trabajo
RUTA_BD = os.environ.get("DB_PATH", "water_management-db")

#Segundos que espera una escritura si otro proceso tiene la base de datos ocupada, antes de dar error
ESPERA_BLOQUEO = 10


def conectar(ruta=None):
    conexion = sqlite3.connect(ruta or RUTA_BD, timeout=ESPERA_BLOQUEO)
    #Modo WAL: los que leen no bloquean al que escribe ni al revés. Sin él, con tres procesos a la vez
    #saldría a menudo el error "database is locked". Se guarda en el propio fichero, pero repetirlo no cuesta nada
    conexion.execute("PRAGMA journal_mode=WAL")
    return conexion


def crear_tablas_compartidas(cursor):
    #Credenciales de las estaciones. Escribe: WM_Registry. Lee: WM_Central
    #El token nunca se guarda en claro: solo su hash SHA-256 en hexadecimal
    cursor.execute('''CREATE TABLE IF NOT EXISTS credenciales
        (id_estacion TEXT PRIMARY KEY,
        ubicacion TEXT NOT NULL,
        hash_token TEXT NOT NULL,
        caduca REAL NOT NULL,
        alta REAL NOT NULL)''')

    #Clave de cifrado de cada estación. Escribe: WM_Central
    cursor.execute('''CREATE TABLE IF NOT EXISTS claves
        (id_estacion TEXT PRIMARY KEY,
        clave TEXT,
        revocada INTEGER NOT NULL DEFAULT 0,
        actualizada REAL NOT NULL)''')

    #Último clima de cada estación, enviado por WM_W. Escribe: API_Central. Lee: WM_Central
    cursor.execute('''CREATE TABLE IF NOT EXISTS clima
        (id_estacion TEXT PRIMARY KEY,
        ciudad TEXT,
        temperatura REAL,
        condicion TEXT,
        alerta INTEGER NOT NULL DEFAULT 0,
        disponible INTEGER NOT NULL DEFAULT 1,
        mensaje TEXT,
        actualizado REAL NOT NULL)''')

    #Registro de auditoría. Escriben: WM_Central y API_Central (sus propios eventos)
    cursor.execute('''CREATE TABLE IF NOT EXISTS auditoria
        (id INTEGER PRIMARY KEY AUTOINCREMENT,
        fecha TEXT NOT NULL,
        quien TEXT,
        ip TEXT,
        accion TEXT NOT NULL,
        resultado TEXT NOT NULL,
        descripcion TEXT)''')

    #Estaciones conocidas por Central y su estado. Escribe: WM_Central. Lee: API_Central
    #El bloqueo se guarda aparte del estado: el estado cambia al desconectarse o al haber una fuga, pero la orden de
    #bloqueo de la central sigue vigente hasta que la propia central la levante
    cursor.execute('''CREATE TABLE IF NOT EXISTS estaciones
        (id TEXT PRIMARY KEY,
        ubicacion TEXT,
        operario_actual TEXT,
        caudal TEXT,
        volumen REAL,
        estado TEXT CHECK( estado IN ('DISPONIBLE', 'SOLICITADA', 'FUGA', 'PARADA', 'REGANDO', 'DESCONECTADA')),
        bloqueo_manual INTEGER NOT NULL DEFAULT 0)''')
    #Si la tabla es de una versión anterior no tiene la columna bloqueo_manual, así que la añadimos
    cursor.execute("PRAGMA table_info(estaciones)")
    if "bloqueo_manual" not in [columna[1] for columna in cursor.fetchall()]:
        try:
            cursor.execute("ALTER TABLE estaciones ADD COLUMN bloqueo_manual INTEGER NOT NULL DEFAULT 0")
        except sqlite3.OperationalError:
            #otro proceso la ha añadido justo a la vez ("duplicate column")
            pass

    #Operarios dados de alta. Escribe: WM_Central. Lee: API_Central
    cursor.execute('''CREATE TABLE IF NOT EXISTS operarios
        (id TEXT PRIMARY KEY,
        nombre TEXT)''')

    #Registro permanente de cada riego. Escribe: WM_Central. Lee: API_Central
    #Un riego está ABIERTO mientras su columna fin está vacía (NULL). inicio y fin son horas (time.time()).
    #actualizado guarda la hora de la última métrica: si la central cae con un riego abierto, es la mejor hora de fin que conocemos
    cursor.execute('''CREATE TABLE IF NOT EXISTS riegos
        (id INTEGER PRIMARY KEY AUTOINCREMENT,
        id_estacion TEXT NOT NULL,
        operario TEXT,
        inicio REAL NOT NULL,
        actualizado REAL NOT NULL,
        fin REAL,
        volumen REAL DEFAULT 0,
        motivo_fin TEXT)''')
