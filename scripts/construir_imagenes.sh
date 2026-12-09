#!/bin/bash
#########################################################################
# Construye las imágenes Docker de los módulos del laboratorio
#########################################################################
# Uso: ./scripts/construir_imagenes.sh [estaciones|operarios|todas]
#   PC 1 (operarios y WM_W):  ./scripts/construir_imagenes.sh operarios   (wm_fo y wm_w)
#   PC 2 (estaciones):        ./scripts/construir_imagenes.sh estaciones
#
# Los dockerfile copian common/ y la carpeta del módulo, así que se construyen desde la RAÍZ del proyecto
# (por eso este script se mueve allí antes de nada, se lance desde donde se lance).
set -e
cd "$(dirname "$0")/.."

QUE=${1:-todas}

construir() {
    echo "[CONSTRUYENDO] $1 (desde $2)"
    docker build -q -t "$1" -f "$2" . > /dev/null
    echo "[OK] $1"
}

case "$QUE" in
    estaciones) construir wm_ws_m WM_WS/ws_m/dockerfile; construir wm_ws_e WM_WS/ws_e/dockerfile ;;
    operarios)  construir wm_fo WM_FO/dockerfile; construir wm_w WM_W/dockerfile ;;
    todas)      construir wm_ws_m WM_WS/ws_m/dockerfile; construir wm_ws_e WM_WS/ws_e/dockerfile
                construir wm_fo WM_FO/dockerfile; construir wm_w WM_W/dockerfile ;;
    *)          echo "Uso: $0 [estaciones|operarios|todas]"; exit 1 ;;
esac
