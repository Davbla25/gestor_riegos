#!/bin/bash
#########################################################################
# Carga laboratorio.env. Lo usan relanzar.sh y relanzar_fo.sh (con "source")
#########################################################################
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
#CONFIG_LAB permite usar otro fichero (por ejemplo, uno de pruebas en local)
FICHERO_CONFIG="${CONFIG_LAB:-$RAIZ/laboratorio.env}"

if [ ! -f "$FICHERO_CONFIG" ]; then
    echo "[ERROR] Falta $FICHERO_CONFIG"
    echo "        Cópialo de laboratorio.env.example y rellena la IP de AWS, la API key del Registry y el certificado"
    exit 1
fi
#set -a: todas las variables del fichero quedan exportadas (las necesitan los docker run con -e)
set -a
source "$FICHERO_CONFIG"
set +a

#-it si hay terminal (lo normal, en su ventana); solo -i si no la hay (por ejemplo, en una prueba automática).
#Va entre comillas simples para que se evalúe dentro de la ventana nueva, que es donde se ejecuta docker run
DOCKER_TTY='$([ -t 0 ] && echo -it || echo -i)'

#IP de este PC para la auditoría: si no está en el fichero, la primera IP de red del equipo
if [ -z "$IP_LAB" ]; then
    IP_LAB=$(hostname -I 2>/dev/null | awk '{print $1}')
fi

#Para lanzar cada módulo en su propia ventana. Sin escritorio (por SSH) o con EN_ESTA_TERMINAL=1 se lanza aquí mismo
en_ventana() {
    local titulo="$1"; shift
    if [ -z "$EN_ESTA_TERMINAL" ] && [ -n "$DISPLAY$WAYLAND_DISPLAY" ] && command -v gnome-terminal >/dev/null; then
        gnome-terminal --title="$titulo" -- bash -c "$*; echo '[!] Proceso finalizado.'; read -p 'Pulsa ENTER para salir'"
    else
        bash -c "$*"
    fi
}
