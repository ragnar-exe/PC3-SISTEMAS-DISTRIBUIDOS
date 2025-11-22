#!/bin/bash
# Colores
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo -e "${YELLOW} INICIANDO PROYECTO EL CURSO FACILITO: PROTOCOLO DE EVALUACIÓN\n${NC}"
echo "Asegúrese de tener 5 publishers corriendo: publisher-1 al publisher-5"
sleep 2
# ==============================================================================
# NIVEL 1: RESGUARDANDO EL TIEMPO
# ==============================================================================
echo -e "\n${YELLOW}[FASE 1] Probando Integridad Temporal...${NC}"
# 1. Inyectamos un mensaje malicioso (Time Travel Attack)
echo " -> Inyectando mensaje del año 2050..."
# Publicar en el tópico correcto del proyecto
docker exec mqtt-broker mosquitto_pub -t "utp/sistemas_distribuidos/grupo1/malicious-node/telemetry" -m '{"deviceId":"malicious-node", "timestamp": "2050-01-01T00:00:00Z", "temperatura": 1000}'
sleep 2
# Verificamos si el suscriptor lo rechazó
if docker logs persistence-subscriber 2>&1 | grep -q "Rejected future packet";
then
  echo -e "${GREEN} ÉXITO: El ataque temporal fue neutralizado.${NC}"
else
  echo -e "${RED} FALLO: El sistema aceptó datos corruptos o no logueó el rechazo.${NC}"
  exit 1
fi
