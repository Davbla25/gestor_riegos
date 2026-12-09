# Contratos de la Release 2

Acuerdos entre los módulos para que cada uno pueda desarrollar su parte sin esperar al otro.
Si algo cambia, se cambia primero aquí y se avisa.

## 1. Reparto

| Aitana | David |
| :-- | :-- |
| WM_Registry: API REST con HTTPS, alta, baja y tokens caducables | Autenticación en la Central: socket con TLS, validación del token y clave única por WS |
| WM_WS (Monitor y Engine): menú de registro y autenticación, cifrado y errores | Cifrado en la Central y opción de revocar claves |
| WM_W: OpenWeather cada 4 s y cambio de ciudades en caliente | API_Central y parada por clima |
| Front: web que consulta API_Central | Auditoría y despliegue en la nube |
| WM_FO: enviar su IP para la auditoría | Base de datos: tablas nuevas |

Van a medias: la memoria, las pruebas de caídas y los prompts (cada uno los suyos).
Cada uno revisa el código del otro antes de fusionarlo: el profesor puede preguntar a cualquiera por cualquier módulo.

## 2. Calendario

| Fecha | Qué |
| :-- | :-- |
| 4 dic | Cerrar este documento. Subir a AWS una versión mínima (Central actual + Kafka) y mantenerla actualizada. |
| 5-7 dic | Cada uno su parte, probando con respuestas simuladas. `common/cifrado.py` el primer día (David). |
| A mitad de semana | Primera prueba juntos Monitor ↔ Central con TLS, autenticación y cifrado. |
| 8-9 dic | Integración y despliegue completo: nube + PC 1 (FO y WM_W) + PC 2 (WS). |
| 10-11 dic | Pruebas de caídas, memoria y explicarnos el código mutuamente. Extras (seguridad de Kafka) solo si sobra tiempo. |

Cada push a `main` despliega con la base de datos vacía: después hay que volver a registrar las estaciones.
No hacer push a `main` durante la corrección.

## 3. Despliegue y configuración

| Dónde | Qué | Puerto |
| :-- | :-- | :-- |
| Nube (AWS) | WM_Central (sockets de las WS) | 8080 |
| Nube | Kafka | 9092 |
| Nube | WM_Registry (HTTPS) | 8443 |
| Nube | API_Central (HTTP) | 8000 |
| Nube | Front (web) | 3000 |
| PC 1 | WM_FO y WM_W | — |
| PC 2 | WM_WS_M y WM_WS_E | 5001… (local) |

Central, Registry y API_Central son **contenedores separados** que comparten la base de datos SQLite por un volumen.
Si uno cae, los demás siguen.

Nada de direcciones, claves ni tokens en el código: argumentos o variables de entorno (`.env`, que no se sube; sí se sube `.env.example`).

| Variable | Quién la usa | Para qué |
| :-- | :-- | :-- |
| `DB_PATH` | Central, Registry, API_Central | Ruta de la BD compartida (`/data/water_management-db`) |
| `REGISTRY_API_KEY` | Registry, Monitor, Postman | Clave de la cabecera `X-API-Key` del Registry |
| `API_CENTRAL_KEY` | API_Central, WM_W | Clave de la cabecera `X-API-Key` para escribir en API_Central |
| `TOKEN_HORAS` | Registry | Validez del token (por defecto 24) |
| `OPENWEATHER_API_KEY` | WM_W | Clave de OpenWeather |
| `REGISTRY_URL`, `API_CENTRAL_URL` | Monitor, WM_W, Front | Direcciones de los servicios |

**Certificados:** uno autofirmado para la nube, con la IP pública de AWS en el SAN, válido para el Registry y el socket de Central.
La clave privada solo está en el servidor. El certificado público (`.crt`) lo llevan las WS para validar la conexión: **nunca `verify=False`**.

- Se genera con `scripts/generar_certificado.sh <IP de AWS>`: crea `certs/central.crt` (público) y `certs/central.key` (privada, nunca en git).
  Si cambia la IP pública de AWS, hay que generarlo de nuevo y repartir el `.crt`.
- Central lo lee de `TLS_CERT` y `TLS_KEY` (por defecto `certs/central.crt` y `certs/central.key`). Sin certificado no arranca.
  `SIN_TLS=1` lo arranca sin TLS, **solo para pruebas en local**.
- En el Monitor basta con envolver el socket antes del `ENQ`:
  `ssl.create_default_context(cafile="central.crt").wrap_socket(socket, server_hostname=<IP de Central>)`.
  Así solo se acepta nuestro certificado, y además se comprueba que la IP está en el SAN.

## 4. Base de datos compartida

SQLite en modo WAL y con `timeout=10` al conectar, porque la usan tres procesos. Cada tabla tiene **un único dueño que escribe**.

Todo está en `common/bd_compartida.py`, que deben usar los tres módulos:
- `conectar()`: abre la BD de `DB_PATH` con WAL y `timeout`. **No usar `sqlite3.connect` directamente.**
- `crear_tablas_compartidas(cursor)`: crea las cuatro tablas de abajo si no existen. El Registry la llama al arrancar.

**`credenciales`** — escribe el Registry, lee Central.

| Columna | Tipo | Contenido |
| :-- | :-- | :-- |
| `id_estacion` | TEXT PK | ID de la WS |
| `ubicacion` | TEXT | Localización indicada en el alta |
| `hash_token` | TEXT | SHA-256 en hexadecimal del token. **El token nunca se guarda en claro.** |
| `caduca` | REAL | Fecha de caducidad (`time.time()`) |
| `alta` | REAL | Fecha del alta |

**`claves`** — escribe Central.

| Columna | Tipo | Contenido |
| :-- | :-- | :-- |
| `id_estacion` | TEXT PK | ID de la WS |
| `clave` | TEXT | Clave de cifrado de esa WS (vacía si se ha revocado) |
| `revocada` | INTEGER | 1 si Central ha revocado la clave |
| `actualizada` | REAL | Fecha del último cambio |

**`clima`** — escribe API_Central (con lo que envía WM_W), lee Central.

| Columna | Tipo | Contenido |
| :-- | :-- | :-- |
| `id_estacion` | TEXT PK | ID de la WS |
| `ciudad` | TEXT | Ciudad consultada |
| `temperatura` | REAL | °C |
| `condicion` | TEXT | Campo `weather[0].main` de OpenWeather (`Rain`, `Clear`…) |
| `alerta` | INTEGER | 1 si no se puede regar |
| `disponible` | INTEGER | 0 si WM_W no pudo consultar OpenWeather |
| `mensaje` | TEXT | Texto del error, si lo hay |
| `actualizado` | REAL | Hora de la última lectura |

**`auditoria`** — escribe Central (y API_Central sus propios eventos).

| Columna | Tipo | Contenido |
| :-- | :-- | :-- |
| `id` | INTEGER PK | Autonumérico |
| `fecha` | TEXT | ISO 8601 con hora (`2026-12-05T10:31:02`) |
| `quien` | TEXT | `WS_01`, `FO-1`, `CENTRAL`, `WM_W`… |
| `ip` | TEXT | IP de origen |
| `accion` | TEXT | Ver lista abajo |
| `resultado` | TEXT | `OK` o `ERROR` |
| `descripcion` | TEXT | Detalle y parámetros. **Nunca tokens ni claves.** |

Acciones: `AUTENTICACION`, `REVOCACION`, `CAMBIO_ESTADO`, `FUGA`, `BLOQUEO`, `ACTIVACION`, `RIEGO_INICIO`, `RIEGO_FIN`,
`ALERTA_CLIMA`, `FIN_ALERTA_CLIMA`, `BAJA`, `ERROR_CIFRADO`, `ERROR`, `PETICION_OPERARIO` (alta, peticiones de riego y de
parada de los FO, con la IP de la cabecera de Kafka). Además de la tabla, Central escribe cada evento como una línea JSON en `auditoria.log`.

`estaciones`, `operarios` y `riegos` siguen como en la Release 1 (las escribe Central).
Nuevos motivos de cierre de un riego: `REVOCACION` y `BAJA`.

## 5. WM_Registry (Aitana)

API REST con HTTPS. Todas las llamadas llevan la cabecera `X-API-Key`; sin ella o incorrecta: `401`.
Debe poder usarse desde Postman: se subirá la colección exportada a `docs/`.

| Método y ruta | Cuerpo | Respuestas |
| :-- | :-- | :-- |
| `POST /estaciones` | `{"id": "WS_01", "ubicacion": "Parque del Oeste"}` | `201 {"id", "token", "caduca"}` · `409` ya existe · `400` datos incorrectos |
| `GET /estaciones/{id}` | — | `200 {"id", "ubicacion", "caduca", "caducado": false}` (nunca el token) · `404` |
| `PUT /estaciones/{id}/token` | — | `200 {"token", "caduca"}`: token nuevo, el anterior deja de valer · `404` |
| `DELETE /estaciones/{id}` | — | `204` · `404` |

- Token: `secrets.token_urlsafe(32)`. Solo se devuelve en el `POST` y en el `PUT`.
- `caduca` va en formato ISO 8601 en el JSON.
- Ni el `id` ni la `ubicacion` pueden contener `#` (es el separador del protocolo).
- Si el Registry está caído, la Central sigue validando tokens con la BD y el riego continúa.

## 6. Monitor ↔ Central (socket)

**Toda la conexión va dentro de TLS** (`ssl` de Python, con el certificado de la nube). Dentro, las tramas de siempre:
`ENQ`/`ACK` y después `<STX>datos<ETX><LRC>`.

### 6.0 Conexiones muertas

Central y Monitor activan el keepalive de TCP con `common.protocol.activar_keepalive(socket)`.
Si el otro extremo desaparece sin cerrar el socket (corte de red, equipo apagado), la conexión se da por perdida
en unos 20 s y se trata como un cierre normal: Central marca la WS `DESCONECTADA` y el Monitor se reconecta.
Funciona igual con TLS, porque actúa por debajo.

### 6.1 Autenticación (sustituye al `REGISTRO` de la Release 1)

Estos mensajes van sin cifrado simétrico, porque todavía no hay clave (los protege el TLS).

| Mensaje | Sentido | Significado |
| :-- | :-- | :-- |
| `AUTH#<id>#<token>` | Monitor → Central | Pide entrar con el token del Registry |
| `AUTH_OK#<id>#<clave>` | Central → Monitor | Correcto. Clave nueva de cifrado para esta WS |
| `AUTH_KO#<id>#<motivo>` | Central → Monitor | Motivos: `NO_REGISTRADA`, `TOKEN_INVALIDO`, `TOKEN_CADUCADO`, `EN_USO` (ese ID ya está conectado) |

- Central toma la ubicación de `credenciales`, genera una clave nueva en cada autenticación y la guarda en `claves`.
- Tras `AUTH_KO`, Central cierra la conexión. El Monitor muestra el motivo y no reintenta solo con un token que no vale.
- Una WS sin autenticar no puede enviar ningún otro mensaje.

### 6.2 Cifrado

- Algoritmo: **Fernet** (librería `cryptography`): AES-128-CBC + HMAC-SHA256.
  Cifrado autenticado: el mensaje no se puede leer y cualquier cambio, o una clave distinta, se detecta (`InvalidToken`).
  El resultado ya es texto en base64, así que nunca contiene el byte `ETX`.
- Un único módulo común, `common/cifrado.py`, con `generar_clave()`, `cifrar(clave, texto)` y `descifrar(clave, texto)`.
  `descifrar` lanza una excepción propia si la clave no corresponde.
- Tras `AUTH_OK`, **todas** las tramas de datos llevan el mensaje cifrado en los dos sentidos: `<STX>cifrado<ETX><LRC>`.
  El LRC se calcula sobre el texto cifrado. `ACK`, `NACK`, `ENQ` y `EOT` van en claro.
- Por dentro, los mensajes son **los mismos de la Release 1** (`ESTADO`, `METRICAS`, `INICIAR_RIEGO`…).
- El `<id>` de dentro del mensaje debe coincidir con el de la conexión autenticada; si no, Central lo rechaza y lo audita, y responde (cifrado) `ERROR#El id del mensaje no corresponde a la estación autenticada`.

### 6.3 Errores de cifrado

| Mensaje | Sentido | Significado |
| :-- | :-- | :-- |
| `ERROR_CIFRADO#<id>` (en claro) | Quien no puede descifrar → el otro | "No entiendo tus mensajes" |

- La trama se acusa con `ACK` (ha llegado bien); lo que falla es la clave.
- Cada lado muestra "Mensajes con WM_Central no comprensibles" / "Imposible conectar con WS X. Mensajes no comprensibles."
  Central lo audita y lo muestra el Front.
- En cuanto llega un mensaje que se descifra bien, la incidencia se da por resuelta y se muestra la recuperación.

### 6.4 Revocación

| Mensaje | Sentido | Significado |
| :-- | :-- | :-- |
| `REVOCAR#<id>` (cifrado con la clave actual) | Central → Monitor | Central borra la clave y la WS queda fuera de servicio (`PARADA`) |

- Si estaba regando, Central cierra el riego (motivo `REVOCACION`) y avisa al operario; el Engine cierra la válvula al recibir `SIN_CLAVE`.
- La conexión **no se cierra**. Central ignora lo que llegue de esa WS hasta que se autentique de nuevo.
- El Monitor borra la clave, avisa al Engine y **no** se reautentica solo: espera a la opción "Autenticar" de su menú,
  que envía `AUTH` por la misma conexión. Con el `AUTH_OK` la WS recupera el servicio con una clave nueva.
- Si se cae la conexión por otro motivo (red, caída de Central), el Monitor sí se reautentica solo con su token.

### 6.5 Latido

| Mensaje | Sentido | Significado |
| :-- | :-- | :-- |
| `LATIDO#<id>` (cifrado) | Engine → (Monitor) → Central | Cada 5 s, siempre que el Engine tenga clave |

- Sirve para detectar una clave alterada aunque la WS no esté regando (si no, el Engine no envía nada en reposo).
- Si Central lo descifra, solo lo acusa con `ACK`. Si no, responde `ERROR_CIFRADO` (apartado 6.3).
  El siguiente latido correcto da la incidencia por resuelta, así que la recuperación se ve en 5 s como mucho.
- Una clave alterada en Central también se detecta: Central no podrá descifrar el latido y avisará.
- No se muestra por consola ni se audita cada latido: solo los cambios (incidencia y recuperación).
- No se usa para detectar caídas: de eso se encarga el keepalive de TCP (apartado 6.0).

### 6.6 Baja de una WS conectada

| Mensaje | Sentido | Significado |
| :-- | :-- | :-- |
| `BAJA#<id>` (cifrado) | Central → Monitor | La WS ya no está en el Registry: Central la desconecta |

- Central revisa `credenciales` cada segundo (en la misma vuelta que la tabla `clima`). Si una WS conectada ya no aparece:
  1. Si regaba, cierra el riego (motivo `BAJA`) y avisa al operario.
  2. Envía `BAJA#<id>`, borra su clave y la quita de `estaciones` (el histórico de `riegos` se conserva). Lo audita.
  3. Cierra la conexión.
- Si la WS dada de baja no está conectada, Central solo la borra de `estaciones` y de `claves`, y lo audita.
- Con la clave revocada no se le puede enviar `BAJA` cifrado: Central cierra la conexión sin mensaje.
- El Monitor muestra "Estación dada de baja en el sistema", envía `SIN_CLAVE` al Engine y **no** se reconecta solo.
- Un token que caduca con la WS conectada **no** la desconecta: el token solo se comprueba al autenticarse.

### 6.7 Menú del Monitor

1. Registrarse en WM_Registry (alta; guarda el token en memoria o en un fichero local fuera de git).
2. Autenticarse en WM_Central.
3. Renovar token.
4. Darse de baja en WM_Registry.

## 7. Monitor ↔ Engine (local)

Igual que en la Release 1, más:

| Mensaje | Sentido | Significado |
| :-- | :-- | :-- |
| `CLAVE#<id>#<clave>` | Monitor → Engine | Clave para cifrar lo que manda a Central. Se envía tras cada `AUTH_OK` y cuando el Engine se (re)conecta al Monitor |
| `SIN_CLAVE#<id>` | Monitor → Engine | Clave revocada o estación dada de baja: cierra la válvula si regaba y no opera |
| `ERROR_CIFRADO#<id>` | Monitor → Engine | Central no entiende los mensajes: el Engine lo muestra |

- El Engine cifra todo lo que va a Central (`METRICAS`, `FIN_RIEGO`, `AUTORIZA_RIEGO`, `INICIAR_RIEGO`, `LATIDO`…).
  El Monitor cifra los suyos (`ESTADO`) y reenvía los del Engine sin tocarlos.
- **Las órdenes de Central las descifra el Monitor** y se las pasa al Engine en claro, como en la Release 1
  (`INICIAR_RIEGO`, `FIN_RIEGO`, `BLOQUEAR`, `ACTIVAR`). El enunciado solo pide que el Engine cifre lo que envía a Central,
  y así el Engine no tiene que distinguir órdenes cifradas de las locales.
- **Si se cae la conexión con Central no hay `SIN_CLAVE`**: el Engine conserva su clave y sigue regando, como en la
  Release 1 (Central recupera el riego al volver). Al reconectar, el Monitor se autentica y le pasa la clave nueva con `CLAVE`.
- Menú del Engine: opción nueva **"Alterar la clave"** (la cambia solo en el Engine), para probar el caso de la guía.
  Otra opción la restaura.
- La comunicación Monitor ↔ Engine es local (mismo PC) y va en claro.

## 8. WM_FO ↔ Central (Kafka)

Sin cambios, salvo la IP para la auditoría: cada mensaje lleva la cabecera de Kafka `ip` con la IP del equipo del operario
(argumento `--ip`, porque dentro de Docker la IP detectada es la del contenedor). No se cifra.

- **Hecho en el FO (Aitana):** `--ip` o `FO_IP`; si no se indica, el FO la detecta (en Docker saldría la del contenedor).
  Probado con Kafka: la cabecera llega en todos los mensajes.
- **Hecho en Central (David):** la lee en `iniciar_kafka` y audita como `PETICION_OPERARIO` el alta y las peticiones de
  riego y de parada (aceptadas o rechazadas). Las consultas (`LISTAR_ESTACIONES`) no se auditan. Las cabeceras son una lista de parejas
  `(nombre, bytes)`: `ip = dict(mensaje.headers or []).get("ip", b"").decode() or None`.

## 9. API_Central (David)

HTTP en el puerto 8000. Responde JSON y permite CORS (la llama el navegador desde el Front).

**Lectura** (sin clave, la web es pública):

| Ruta | Devuelve |
| :-- | :-- |
| `GET /estaciones` | Lista: `id`, `ubicacion`, `estado`, `operario`, `caudal`, `volumen`, `registrada`, `token` (`VIGENTE`/`CADUCADO`/`SIN_TOKEN`), `token_caduca` (ISO), `clave` (`ACTIVA`/`REVOCADA`/`SIN_CLAVE`), `alerta_clima`, `incidencia` |
| `GET /estaciones/{id}` | Lo mismo de una WS |
| `GET /operarios` | `id`, `nombre` |
| `GET /riegos?en_curso=1` | Riegos en curso (sin el filtro, el histórico, el más reciente primero): `id_estacion`, `operario`, `inicio`, `fin`, `volumen`, `motivo_fin` (fechas en ISO) |
| `GET /clima` | Por WS: `ciudad`, `temperatura`, `condicion`, `alerta`, `disponible`, `mensaje`, `actualizado` |
| `GET /eventos?ultimos=50` | Últimos eventos de la auditoría (mensajes, errores y alertas para el Front) |

Nunca devuelve tokens ni claves, solo su estado.

- En `/estaciones` salen también las WS dadas de alta en el Registry que aún no se han autenticado: `estado` es `null`.
- `incidencia` es `true` si el último evento `ERROR_CIFRADO` de la WS en la auditoría es un error y la WS está conectada.
- `/riegos` y `/eventos` aceptan `?ultimos=N` (1 a 500, por defecto 100); fuera de rango: `400`.
- Errores siempre en JSON (`{"error": "..."}`): `404` ruta o WS inexistente, `405` método no permitido,
  `503` si la BD no está disponible (por ejemplo, si Central aún no ha creado sus tablas).

**Escritura** (cabecera `X-API-Key` con `API_CENTRAL_KEY`; sin ella: `401`):

| Ruta | Cuerpo | Respuesta |
| :-- | :-- | :-- |
| `PUT /clima/{id}` | `{"ciudad": "Alicante", "temperatura": 12.3, "condicion": "Rain", "alerta": true}` | `200` · `404` si la WS no existe |
| `PUT /clima/{id}` (OpenWeather no responde) | `{"ciudad": "Alicante", "disponible": false, "mensaje": "..."}` | `200` |

## 10. WM_W (Aitana)

- Lee de un fichero `ciudades.txt` qué ciudad corresponde a cada WS (`WS_01=Alicante`), y se puede cambiar desde su menú
  sin reiniciar nada.
- Cada 4 s consulta OpenWeather (`/data/2.5/weather?q=<ciudad>&units=metric`) y envía `PUT /clima/{id}` por cada WS.
  Si dos WS comparten ciudad, una sola consulta. Plan gratuito: 60 llamadas/min, es decir, **4 ciudades distintas** como máximo.
- Alerta si `temp < 0` o si llueve: `weather[0].main` es `Rain`, `Drizzle` o `Thunderstorm` (incluimos también `Snow`).
- Si OpenWeather no responde: envía `disponible: false` y **no** cancela una alerta vigente.
- Si API_Central no responde: lo muestra y reintenta en la siguiente vuelta.

## 11. Parada por clima (David)

Hecho. Central revisa la tabla `clima` cada segundo (en la misma vuelta que las bajas) y deja cada WS conectada como le toca.
No guarda en memoria qué estaciones paró el clima: lo deduce de la BD, así que tras un reinicio lo vuelve a aplicar.

| Alerta | Estado de la WS | Central |
| :-- | :-- | :-- |
| Sí | `DISPONIBLE` | Envía `BLOQUEAR` y la pasa a `PARADA` **sin** marcar el bloqueo manual |
| Sí | `REGANDO` | Envía `FIN_RIEGO`. Cuando la WS contesta `FIN_RIEGO#id#volumen`, el riego se cierra como `NORMAL` (resumen al operario) y en la vuelta siguiente se aplica la fila anterior |
| No | `PARADA`, sin bloqueo manual y con la clave activa | Envía `ACTIVAR` y la pasa a `DISPONIBLE` |

- Las órdenes son las de siempre (`BLOQUEAR`, `FIN_RIEGO`, `ACTIVAR`), cifradas: **el Monitor y el Engine no necesitan nada nuevo.**
- Una WS que se autentica con la alerta vigente queda `PARADA` y recibe `BLOQUEAR` tras el `AUTH_OK`.
- Durante la alerta, "Activar" desde el menú de Central se rechaza. "Bloquear" una WS ya parada solo anota el bloqueo
  manual: seguirá parada cuando acabe la alerta.
- Se avisa a los operarios (`INFO#ALL#...` y `INFO#<op>#...`) y se audita (`BLOQUEO`, `ACTIVACION`, `RIEGO_FIN`).
- Decidido (David, 09/12): con riego en curso, Central le manda `FIN_RIEGO` en vez de esperar (un riego indefinido
  no acabaría nunca). Pendiente de confirmar con el profesor.

## 12. Front (Aitana)

- Página web que pide los datos a API_Central cada 2 s (sin acceso directo a la BD). Varias pestañas a la vez sin problema.
- Muestra: estaciones con su color de estado, registro, activación, token, clave y localización; riegos en curso;
  clima y alertas de WM_W; operarios; mensajes y errores (`/eventos`).
- Si API_Central no responde, lo muestra ("API_Central no disponible") y sigue reintentando.

**Hecho (Aitana), en `WM_Front/`.** Servidor Node.js sin dependencias (`servidor.js`) que sirve la página y reenvía
`GET /api/<ruta>` a API_Central (solo `estaciones`, `riegos`, `clima`, `operarios` y `eventos`). El navegador solo habla
con el Front: no necesita la dirección de API_Central ni CORS. Probado con la API_Central real, su caída y su vuelta.

**Despliegue en la nube (David):** servicio en el `docker-compose.yml`, construido desde la raíz.

```yaml
  front:
    build: { context: ., dockerfile: WM_Front/dockerfile }
    restart: unless-stopped
    ports: ["3000:3000"]
    environment:
      API_CENTRAL_URL: http://api_central:8000   # nombre del servicio de API_Central en el compose
```

No depende de API_Central para arrancar (`depends_on` no hace falta): si no está, la página lo muestra. Abrir el 3000
en el Security Group de AWS. El panel se ve en `http://<IP de AWS>:3000`.

## 13. Mensajes de error comunes

Visibles en Central y Front: "Imposible conectar con WS X. Mensajes no comprensibles.", "WS X no disponible. WS fuera de servicio.",
"Imposible acceder al clima. Conexión con OpenWeather no disponible."

Visibles en la WS: "Imposible conectar con WM_Central.", "WM_Registry no responde.", "Mensajes con WM_Central no comprensibles."

## 14. Pendiente de acordar

1. **Decidido (David): con alerta de clima y riego en curso, Central manda `FIN_RIEGO`** (apartado 11). Falta que lo confirme el profesor.
2. Formato de `ciudades.txt` (apartado 10).
3. **Hecho (David): Central ya no acepta `REGISTRO`.** Daba de alta una WS sin pasar por el Registry. Ahora, a una
   conexión sin autenticar solo le admite `AUTH`; a lo demás responde `ERROR#Estación no autenticada: envía AUTH antes
   que cualquier otro mensaje` y lo audita. Para salir de `FUGA` la WS se autentica de nuevo con su token.
4. **Cifrado de los mensajes: falta el lado de la WS (Aitana).** Central ya lo tiene hecho (commit `9df2956`): cifra y
   descifra todas las tramas tras `AUTH_OK`, envía y recibe `ERROR_CIFRADO`, muestra y audita la incidencia y su
   recuperación, acepta el `LATIDO` y rechaza los mensajes con un id que no es el de la sesión. Falta el Monitor y el
   Engine (apartados 6.2, 6.3, 6.5 y 7); en cuanto estén, lo probamos juntos.
   **Hecho (David):** solo un `LATIDO` descifrado bien (o una nueva autenticación) cierra la incidencia. Antes la
   cerraba cualquier mensaje descifrado: con solo la clave del Engine alterada, un `ESTADO` del Monitor la cerraba.
5. **Un solo certificado para Registry y Central.** El Registry lo lee de `CERT_FILE`/`KEY_FILE` y el Monitor de `CA_CERT`
   (por defecto `certs/servidor.*`); Central de `TLS_CERT`/`TLS_KEY` (`certs/central.*`). Aitana cambia los valores por
   defecto del Registry y del Monitor a `certs/central.crt` y `certs/central.key`, los que crea `scripts/generar_certificado.sh`.
   **Hecho (Aitana).**
6. **API_Central falla si no existe la tabla `estaciones` (David).** La crea Central (`db_manager.iniciar_bd`), pero
   API_Central consulta `estaciones` en `PUT /clima` y `GET /estaciones`. Con una BD nueva, si API_Central arranca antes
   que Central (o Central está caída), todo responde `503` ("no such table: estaciones"). Propuesta: crear también
   `estaciones` (y `operarios`, `riegos`) con `CREATE TABLE IF NOT EXISTS` al arrancar API_Central, o pasar su creación
   a `bd_compartida.crear_tablas_compartidas`. Resiliencia: un componente caído no debe tumbar a los demás.
   **Hecho (David):** `crear_tablas_compartidas` crea también `estaciones`, `operarios` y `riegos`, y API_Central la llama al
   arrancar (el Registry ya lo hacía). Con la BD nueva y Central sin arrancar, la API responde `200` con listas vacías.
7. **WM_W cancela la alerta de una WS que se quita del fichero de ciudades (Aitana).** Manda su última lectura buena
   con `alerta: false` (API_Central solo cambia la alerta con una lectura completa). Probado con API_Central real.
