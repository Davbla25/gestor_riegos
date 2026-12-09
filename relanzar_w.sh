#!/bin/bash
# PC 1 del laboratorio: oficina meteorológica (WM_W)
# Uso: ./relanzar_w.sh
#
# Antes, una vez: rellenar laboratorio.env (OPENWEATHER_API_KEY, API_CENTRAL_KEY) y construir la imagen con
# ./scripts/construir_imagenes.sh operarios
# Las ciudades están en WM_W/ciudades.txt: se pueden cambiar a mano o desde el menú, sin reiniciar nada

source "$(dirname "$0")/scripts/config_laboratorio.sh"

[ -z "$OPENWEATHER_API_KEY" ] && { echo "[ERROR] Falta OPENWEATHER_API_KEY en laboratorio.env"; exit 1; }
[ -z "$API_CENTRAL_KEY" ] && { echo "[ERROR] Falta API_CENTRAL_KEY en laboratorio.env"; exit 1; }

docker rm -f wm-w >/dev/null 2>&1

#Se monta la CARPETA WM_W (no solo ciudades.txt): el menú guarda el fichero con un temporal que luego se renombra,
#y un fichero montado suelto no se puede reemplazar. Así además los cambios se ven fuera del contenedor.
#Las claves van con -e sin valor: Docker las toma del entorno y no aparecen en la línea de comandos
en_ventana "WM_W" "docker run $DOCKER_TTY --rm --name wm-w \
    -e OPENWEATHER_API_KEY -e API_CENTRAL_KEY -v '$RAIZ/WM_W':/datos \
    wm_w --api-central $API_CENTRAL_URL"
