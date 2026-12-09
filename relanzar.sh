#!/bin/bash
# PC 2 del laboratorio: estaciones de riego (Monitor + Engine)
# Uso: ./relanzar.sh <numero> <m|e|ambos>
#   ./relanzar.sh 2 m       -> relanza solo el Monitor de WS_02
#   ./relanzar.sh 2 e       -> relanza solo el Engine de WS_02
#   ./relanzar.sh 2 ambos   -> relanza la estación completa
#
# Antes, una vez: rellenar laboratorio.env y construir las imágenes con ./scripts/construir_imagenes.sh estaciones
# La configuración (IP de AWS, API key del Registry, certificado) sale de laboratorio.env: aquí no hay nada fijo

N=$1
PARTE=${2:-ambos}
[ -z "$N" ] && { echo "Uso: $0 <numero> <m|e|ambos>"; exit 1; }

source "$(dirname "$0")/scripts/config_laboratorio.sh"

ID=$(printf "WS_%02d" "$((10#$N))")
PUERTO=$((5000 + 10#$N))

#el certificado público de la nube se monta dentro del Monitor: sin él no puede validar ni el Registry ni la Central
CERT=$(realpath -e "$RAIZ/$CERTIFICADO" 2>/dev/null || realpath -e "$CERTIFICADO" 2>/dev/null)
if [ -z "$CERT" ]; then
    echo "[ERROR] No se encuentra el certificado $CERTIFICADO (cópialo del servidor de AWS: certs/central.crt)"
    exit 1
fi
[ -z "$REGISTRY_API_KEY" ] && echo "[AVISO] REGISTRY_API_KEY vacía en laboratorio.env: el Monitor no podrá darse de alta"

docker network create red-ws01 2>/dev/null || true

lanzar_monitor() {
    docker rm -f ${ID}-monitor >/dev/null 2>&1
    #-e REGISTRY_API_KEY sin valor: Docker la toma del entorno, así la clave no aparece en la línea de comandos
    en_ventana "Monitor $ID" "docker run $DOCKER_TTY --rm --name ${ID}-monitor --network red-ws01 \
        -e REGISTRY_API_KEY -v '$CERT':/certs/central.crt:ro \
        wm_ws_m --id $ID --ubicacion 'Lab $((10#$N))' --central $CENTRAL --registry $REGISTRY_URL \
        --puerto-local $PUERTO"
}

lanzar_engine() {
    docker rm -f ${ID}-engine >/dev/null 2>&1
    en_ventana "Engine $ID" "docker run $DOCKER_TTY --rm --name ${ID}-engine --network red-ws01 \
        wm_ws_e --id $ID --monitor ${ID}-monitor:${PUERTO}"
}

case "$PARTE" in
    m)    lanzar_monitor ;;
    e)    lanzar_engine ;;
    ambos) if [ -n "$EN_ESTA_TERMINAL" ]; then
               echo "Con EN_ESTA_TERMINAL=1 cada parte necesita su terminal: lanza 'm' en una y 'e' en otra"; exit 1
           fi
           lanzar_monitor; sleep 1; lanzar_engine ;;
    *)    echo "Parte no válida: usa m, e o ambos"; exit 1 ;;
esac
