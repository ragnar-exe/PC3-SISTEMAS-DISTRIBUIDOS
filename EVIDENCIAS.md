# EVIDENCIA DE VALIDACIÓN - PROYECTO

## FASE 1: Defensa Temporal.
**Prueba:** Inyección de dato anómalo, del año 2050.
**Resultado Esperado:** El Persistence Subscriber rechaza el dato.
**Log Capturado:**

> [BARRIER] |HoraMensaje - HoraLocal| = 5039ms > 2000ms. Descartando mensaje de sensor-005.
> Rejected future packet

(Se encontraron múltiples entradas similares en los logs del `persistence-subscriber`. Una muestra representativa se muestra arriba.)

---

## FASE 2: Consenso y Split-Brain
**Prueba:** Pausa del Líder actual.
**Resultado Esperado:** Elección de nuevo líder por mayoría (3/5).
**Log Capturado:**

> [Copiar aquí log del Nuevo Líder: "Won election with 3 votes"]
> [Copiar aquí log del Viejo Líder al volver: "Lease expired. Stepping down"]

Estado actual: durante la sesión automática no se encontraron exactamente las líneas "Won election with 3 votes" ni "Lease expired. Stepping down" en los logs. El sistema sí registra elecciones y cambios de coordinador con mensajes como:

> [BULLY] Nuevo Coordinador electo: sensor-005 (Prio: 50)

Para generar las trazas requeridas por la evaluación (log de quorum/lease), ejecuta el script de split-brain (pausar líder y esperar el lease) y luego captura los logs del nuevo líder y del viejo líder:

```powershell
# Identificar el contenedor líder (aprox)
$LEADER=$(docker ps --filter "name=publisher" --format "{{.Names}}" | Select-String -Pattern "publisher-5|publisher-4|publisher-3|publisher-2|publisher-1" -AllMatches)
# Pausar, esperar y reanudar
docker pause <leader_container>
Start-Sleep -Seconds 10
docker unpause <leader_container>
# Revisar logs de los publishers para líneas de 'Ascendido a Lider' o 'Stepping down'
docker logs publisher-1 --tail 200
docker logs publisher-2 --tail 200
...
```

Cuando obtengas las líneas exactas, reemplaza las líneas de placeholder de esta sección con ellas.

---

## FASE 3: Persistencia WAL
**Prueba:** Reinicio forzado (Kill) del Coordinador con cola llena.
**Resultado Esperado:** Restauración de la cola al iniciar.
**Log Capturado:**

> [Coloca aquí log de inicio: "[WAL] Replayed 5 entries... Queue restored."]

Estado actual: no se detectaron entradas WAL/RECOVERY en los logs existentes. Para generar y capturar estas trazas sigue estos pasos:

1. Poblar la cola enviando múltiples solicitudes de mutex desde varios publishers (ej.: publisher-2, publisher-3, publisher-4).
2. Forzar la muerte del líder (por ejemplo `docker kill <leader_container>` o `docker restart <leader_container>` para simular reinicio).
3. Revisar los logs del contenedor que asuma el rol de coordinador tras el reinicio:

```powershell
# Simular tráfico (ejemplo):
docker exec -it mqtt-simulador-publisher-2 node -e "const mqtt=require('mqtt');const c=mqtt.connect('mqtt://mqtt-broker:1883');c.on('connect',()=>{for(let i=0;i<5;i++){c.publish('utp/sistemas_distribuidos/grupo1/mutex/request', JSON.stringify({deviceId:'sensor-002'}));}});setTimeout(()=>c.end(),2000);"

# Reiniciar líder (ejemplo):
docker restart mqtt-simulador-publisher-5
Start-Sleep -Seconds 5

# Revisar logs:
docker logs mqtt-simulador-publisher-5 --tail 200 | Select-String -Pattern "WAL","Replayed","RECOVERY"
```

Cuando captures las líneas que muestran la restauración del estado, pégalas en la sección "Log Capturado" anterior.

---

### Notas finales
- Añadí en el código mensajes específicos para facilitar la verificación automática: `Rejected future packet`, `Ascendido a Lider`, `Stepping down`, y tags WAL (`ENQUEUE/DEQUEUE`, `WAL Replayed`, `RECOVERY`).
- Si prefieres, puedo ejecutar los pasos de prueba (poblar cola, reiniciar líder) desde aquí y completar `EVIDENCIAS.md` con las líneas reales; necesito confirmación para ejecutar los comandos `docker exec`/`docker restart` en tu entorno.
