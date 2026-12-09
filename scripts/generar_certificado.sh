#!/bin/sh
#########################################################################
# Genera el certificado autofirmado de la nube (WM_Central y WM_Registry)
#########################################################################
# Uso: ./scripts/generar_certificado.sh <IP pública de AWS>
#
# Crea en certs/:
#   central.crt -> certificado PÚBLICO. Lo llevan las estaciones para comprobar que hablan con nuestra nube.
#   central.key -> clave PRIVADA. Solo en el servidor. Nunca se sube a git (.gitignore ignora *.key).
#
# La IP va en el SAN (Subject Alternative Name): es el campo que comprueba el cliente para saber que el certificado
# es de la máquina a la que se conecta. Si cambia la IP de AWS hay que generarlo otra vez y repartir el .crt nuevo.
set -e

IP="$1"
if [ -z "$IP" ]; then
    echo "Uso: $0 <IP pública de AWS>"
    exit 1
fi

mkdir -p certs
#RSA de 2048 bits, válido un año, sin contraseña en la clave privada (Central la carga al arrancar sin nadie delante).
#127.0.0.1 y localhost están para poder probarlo en local
openssl req -x509 -newkey rsa:2048 -noenc -days 365 \
    -keyout certs/central.key -out certs/central.crt \
    -subj "/CN=WaterManagement" \
    -addext "subjectAltName=IP:$IP,IP:127.0.0.1,DNS:localhost"
chmod 600 certs/central.key

echo "Certificado generado para $IP:"
openssl x509 -in certs/central.crt -noout -subject -enddate -ext subjectAltName
