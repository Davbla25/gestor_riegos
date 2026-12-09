#!/bin/bash
# PC 1 del laboratorio: operarios de campo (WM_FO)
# Uso: ./relanzar_fo.sh <ID_OPERARIO> [fichero_servicios]
#   ./relanzar_fo.sh FO_01
#   ./relanzar_fo.sh FO_02 WM_FO/servicios.txt
#
# Antes, una vez: rellenar laboratorio.env y construir la imagen con ./scripts/construir_imagenes.sh operarios
# El broker (IP de AWS) y la IP de este PC salen de laboratorio.env: aquí no hay nada fijo

ID=$1
FICHERO=$2
[ -z "$ID" ] && { echo "Uso: $0 <ID_OPERARIO> [fichero]"; exit 1; }

source "$(dirname "$0")/scripts/config_laboratorio.sh"

docker rm -f ${ID}-fo >/dev/null 2>&1

ARGS_FICHERO=""
OPC_FICHERO=""
if [ -n "$FICHERO" ]; then
    [ -f "$FICHERO" ] || { echo "[ERROR] No existe el fichero $FICHERO"; exit 1; }
    # Monta el fichero dentro del contenedor (solo lectura)
    ARGS_FICHERO="-v '$(realpath "$FICHERO")':/app/servicios.txt:ro"
    OPC_FICHERO="--fichero /app/servicios.txt"
fi

#--ip: dentro de Docker el FO vería la IP del contenedor; la auditoría necesita la de este PC
echo "[INFO] Operario $ID -> Kafka $KAFKA, IP para la auditoría: $IP_LAB"
en_ventana "Operario $ID" "docker run $DOCKER_TTY --rm --name ${ID}-fo $ARGS_FICHERO \
    wm_fo --broker $KAFKA --id $ID --nombre '$ID' --ip $IP_LAB $OPC_FICHERO"
