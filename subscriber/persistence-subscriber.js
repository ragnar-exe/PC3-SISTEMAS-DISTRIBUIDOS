// /subscriber/persistence-subscriber.js
// Fase 1 (Time): Implementada la Barrera de Entrada Temporal.
// - Descarta mensajes con |HoraMensaje - HoraLocal| > 2s.
// - Excepción: si el `lamport_ts` del mensaje es mayor que el último visto para ese device
//   Y el vector clock es consistente, se acepta el mensaje y se fuerza el uso del timestamp
//   del mensaje para persistir.

const mqtt = require('mqtt');
const { InfluxDB, Point } = require('@influxdata/influxdb-client');
const config = require('../config'); // Nuestra config MQTT

// --- Configuración InfluxDB (leída desde variables de entorno) ---
const influxUrl = process.env.INFLUXDB_URL || 'http://localhost:8086';
const influxToken = process.env.INFLUXDB_TOKEN || 'mySuperSecretToken123!';
const influxOrg = process.env.INFLUXDB_ORG || 'utp';
const influxBucket = process.env.INFLUXDB_BUCKET || 'sensors';

// --- Configuración MQTT ---
const brokerUrl = `mqtt://${config.broker.address}:${config.broker.port}`;
const topic = config.topics.telemetry('+'); // Escucha telemetría de todos los dispositivos
const clientId = `persistence_sub_${Math.random().toString(16).slice(2, 8)}`;

// --- Configuración Reloj Vectorial ---
const VECTOR_PROCESS_COUNT = 3;
const PROCESS_ID = parseInt(process.env.PROCESS_ID || '2'); // Nuestro ID es 2
let vectorClock = new Array(VECTOR_PROCESS_COUNT).fill(0);

// --- Seguimiento de últimos Lamport por dispositivo (para excepciones) ---
const lastLamportByDevice = {};

// --- Reloj Lógico de Lamport para el suscriptor ---
let lamportClock = 0;

// --- Inicialización Clientes ---
console.log('[INFO] Iniciando Suscriptor de Persistencia...');

// Cliente InfluxDB
const influxDB = new InfluxDB({ url: influxUrl, token: influxToken });
const writeApi = influxDB.getWriteApi(influxOrg, influxBucket, 'ns'); // Precisión en nanosegundos
console.log(`[INFO] Conectado a InfluxDB: ${influxUrl}, Org: ${influxOrg}, Bucket: ${influxBucket}`);

// Cliente MQTT
const mqttClient = mqtt.connect(brokerUrl, { clientId });

mqttClient.on('connect', () => {
  console.log(`[INFO] Conectado al broker MQTT en ${brokerUrl}`);
  mqttClient.subscribe(topic, { qos: 1 }, (err) => {
    if (!err) {
      console.log(`[INFO] Suscrito a telemetría en: ${topic}`);
    } else {
      console.error('[ERROR] Error al suscribirse a MQTT:', err);
    }
  });
});

mqttClient.on('error', (error) => {
  console.error('[ERROR] Error de conexión MQTT:', error);
});

// --- Procesamiento de Mensajes ---
mqttClient.on('message', (receivedTopic, message) => {
  // --- REGLA 3 (LAMPORT): Parte 1 (Evento Interno) ---
  // Incrementamos nuestro reloj local por el evento de "recibir mensaje".
  lamportClock++;

 // --- REGLA 1 (VECTORIAL): Evento interno ---
  // El evento de "recibir" incrementa nuestro propio reloj (P_2)
  vectorClock[PROCESS_ID]++; 

  console.log(`\n[MSG] Mensaje recibido en [${receivedTopic}]`);
  try {
    const data = JSON.parse(message.toString());
    const deviceId = data.deviceId;

    // --- BARRERA TEMPORAL ESTRICTA ---
    // Parsear timestamp del mensaje
    const msgTimeMs = data.timestamp ? Date.parse(data.timestamp) : NaN;
    const localNow = Date.now();

    // Funcion auxiliar para comprobar consistencia vectorial
    function isVectorConsistent(receivedVec, localVec) {
      // Encontrar probable index del emisor: donde received > local
      let senderIndex = -1;
      for (let i = 0; i < Math.min(receivedVec.length, localVec.length); i++) {
        if (receivedVec[i] > localVec[i]) {
          if (senderIndex === -1) senderIndex = i;
          else return false; // si más de un indice crece, no es consistente
        }
      }
      if (senderIndex === -1) return false; // no encontramos un emisor claro

      // Para j != senderIndex: received[j] must be <= local[j]
      for (let j = 0; j < Math.min(receivedVec.length, localVec.length); j++) {
        if (j === senderIndex) continue;
        if ((receivedVec[j] || 0) > (localVec[j] || 0)) return false;
      }
      return true;
    }

    // Si timestamp inválido, descartamos
    if (isNaN(msgTimeMs)) {
      console.warn('[BARRIER] Timestamp inválido. Descartando mensaje.');
      return;
    }

    const delta = Math.abs(msgTimeMs - localNow);
    const receivedLamportTS = data.lamport_ts || 0;
    const receivedVectorClock = data.vector_clock || new Array(VECTOR_PROCESS_COUNT).fill(0);

    // Excepción: permitir si Lamport del mensaje > último visto para ese dispositivo
    // y el vector clock es consistente respecto al nuestro.
    const lastSeenLamport = lastLamportByDevice[deviceId] || 0;
    const vectorOK = isVectorConsistent(receivedVectorClock, vectorClock);

    if (delta > 2000 && !(receivedLamportTS > lastSeenLamport && vectorOK)) {
      console.warn(`[BARRIER] |HoraMensaje - HoraLocal| = ${delta}ms > 2000ms. Descartando mensaje de ${deviceId}.`);
      // Mensaje específico requerido por el script de caos
      console.warn('Rejected future packet');
      return; // DESCARTAR
    }

    if (delta > 2000 && (receivedLamportTS > lastSeenLamport && vectorOK)) {
      console.log(`[BARRIER] Excepción aplicada para ${deviceId}: Lamport mayor y vector consistente. Forzando HoraLocal (usando timestamp del mensaje).`);
      // Si aplicamos la excepción, actualizamos el timestamp que usaremos para persistir
      // y también actualizamos nuestra marca de último Lamport para ese device.
      lastLamportByDevice[deviceId] = receivedLamportTS;
    }

    // --- REGLA 3 (LAMPORT): Parte 2 (Fusión) ---
    lamportClock = Math.max(lamportClock, receivedLamportTS);
    console.log(`[LAMPORT] Reloj local actualizado a: ${lamportClock} (recibido: ${receivedLamportTS})`);

    // --- REGLA 3 (VECTORIAL): Parte 2 (Fusión) ---
    // Fusionamos los relojes: tomamos el máximo de cada posición
    for (let i = 0; i < VECTOR_PROCESS_COUNT; i++) {
      vectorClock[i] = Math.max(vectorClock[i], receivedVectorClock[i] || 0);
    }
    console.log(`[VECTOR] Reloj local actualizado a: [${vectorClock.join(',')}] (recibido: [${receivedVectorClock.join(',')}])`);

    if (!deviceId || data.temperatura === undefined || data.humedad === undefined) {
      console.warn('[WARN] Mensaje incompleto recibido, ignorando:', data);
      return;
    }

    // Crear un punto de datos para InfluxDB
    // Si aplicamos la excepción de aceptación forzada (delta>2s pero permitido), usaremos el timestamp del mensaje
    const pointTimestamp = new Date(data.timestamp || Date.now());

    const point = new Point('sensor_data')
      .tag('device_id', deviceId)
      .floatField('temperature', data.temperatura)
      .floatField('humidity', data.humedad)

      // Relojes Lógicos (Lamport)
      .intField('lamport_ts_sensor', receivedLamportTS)
      .tag('lamport_ts_persistence', lamportClock.toString())

      // --- NUEVO: Añadimos relojes vectoriales a InfluxDB ---
      // (InfluxDB no soporta arrays nativos, los guardamos como strings)
      .tag('vector_clock_sensor', JSON.stringify(receivedVectorClock))
      .tag('vector_clock_persistence', JSON.stringify(vectorClock))

      .timestamp(pointTimestamp);

    console.log(`[DB] Preparando punto para InfluxDB: ${point.toString()}`);

    // Escribir el punto en InfluxDB
    writeApi.writePoint(point);
    
   // Forzar el envío inmediato de los datos
    writeApi.flush()
      .then(() => {
        console.log('[DB] Punto escrito exitosamente en InfluxDB.');
      })
      .catch(error => {
        console.error('[ERROR] Error al escribir en InfluxDB:', error);
        // En esta sección se podría implementar lógica de reintento o dead-letter queue
      });

  } catch (error) {
    console.error('[ERROR] Error al procesar mensaje MQTT o escribir en DB:', error);
  }
});

// --- Manejo de Cierre Limpio ---
process.on('SIGINT', async () => {
  console.log('\n[INFO] Cerrando conexiones...');
  mqttClient.end();
  try {
    await writeApi.close();
    console.log('[INFO] Conexión InfluxDB cerrada.');
  } catch (e) {
    console.error('[ERROR] Error cerrando InfluxDB:', e);
  }
  process.exit(0);
});