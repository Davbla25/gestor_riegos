# Despliegue en la nube (AWS)

Un push a `main` despliega solo (`.github/workflows/deploy.yml`): en el servidor hace `git pull`, comprueba que están
los ficheros que no van en git, y después `docker compose down -v` y `up -d --build`.
**Cada despliegue empieza con la BD vacía** (`down -v`): las estaciones tienen que darse de alta otra vez en el Registry.
Un reinicio o una caída de un contenedor sí conserva la BD.

| Servicio | Puerto | Protocolo |
| :-- | :-- | :-- |
| WM_Central | 8080 | Socket con TLS |
| Kafka | 9092 | Kafka |
| WM_Registry | 8443 | HTTPS |
| API_Central | 8000 | HTTP |
| Front | 3000 | HTTP |

## 1. Preparar el servidor (una sola vez)

**Grupo de seguridad de la instancia** (consola de AWS → EC2 → Security Groups → Inbound rules): abrir TCP
8080, 9092, 8443, 8000 y 3000, además del 22 para SSH.

**En el servidor** (por SSH, dentro de la carpeta del proyecto, `~/gestor_riegos`):

Certificado de la nube, con la IP pública fija en el SAN. La clave privada no sale nunca del servidor:

```bash
mkdir -p certs
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
    -keyout certs/central.key -out certs/central.crt \
    -subj "/CN=WaterManagement" \
    -addext "subjectAltName=IP:44.221.249.166,IP:127.0.0.1,DNS:localhost"
chmod 600 certs/central.key
```

Fichero `.env` con las claves de las APIs, generadas al azar (ver `.env.example`):

```bash
cat > .env <<EOF
KAFKA_PUBLIC_IP=44.221.249.166
REGISTRY_API_KEY=$(openssl rand -hex 32)
API_CENTRAL_KEY=$(openssl rand -hex 32)
TOKEN_HORAS=24
EOF
chmod 600 .env
```

Comprobar que `docker compose` acepta la configuración (no muestra nada si está bien):

```bash
docker compose config --quiet
```

Opcional: el volumen de la versión anterior (`central_data`) ya no se usa. Se puede borrar con
`docker volume ls` y `docker volume rm <nombre>_central_data`.

**Espacio en disco.** Cada despliegue construye cinco imágenes. El despliegue borra las imágenes huérfanas y la caché de
construcción, y no apaga nada si quedan menos de 1,5 GB libres. Para ver el espacio y liberarlo a mano (no borra volúmenes):

```bash
df -h /
docker system df
docker system prune -a -f
```

Con un disco de 8 GB va justo: conviene ampliarlo a 20 GB (EC2 → Volumes → Modify volume; en Ubuntu se aplica al reiniciar).

## 2. Preparar los PC del laboratorio

- Copiar el certificado **público** del servidor a `certs/central.crt` de cada PC (el `.crt`, nunca el `.key`):
  `scp <usuario>@44.221.249.166:gestor_riegos/certs/central.crt certs/`
- En `laboratorio.env`, poner `REGISTRY_API_KEY` y `API_CENTRAL_KEY` con los mismos valores que el `.env` del servidor.
  Se copian a mano: no se envían por correo ni se suben a git.

## 3. Desplegar y comprobar

1. Push a `main`. Si falta el certificado o el `.env`, el despliegue falla con el motivo **sin apagar** lo que había.
2. En el servidor: `docker compose ps` (los cuatro servicios `running`) y `docker compose logs central`
   (debe decir "TLS activado").
3. Desde un PC con el certificado:
   - `curl --cacert certs/central.crt https://44.221.249.166:8443/estaciones/X -H "X-API-Key: <clave>"` → `404` en JSON.
   - `curl http://44.221.249.166:8000/estaciones` → `[]` tras un despliegue.

El certificado vale un año. Si se genera otro, hay que copiar el `.crt` nuevo a los PC.
