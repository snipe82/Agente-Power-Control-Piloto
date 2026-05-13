const { BigQuery } = require('@google-cloud/bigquery');
const axios = require('axios');
const cron = require('node-cron');
const fs = require('fs');

// --- CONFIGURACIÓN ---
const STATE_FILE = './estado.json';
const CREDENTIALS_FILE = './credenciales.json';

// La URL base (IP y puerto) de tu PowerControl local
const POWERCONTROL_BASE_URL = 'http://localhost:3015/api/v1/events';

// Inicializar BigQuery usando el archivo de credenciales
const bigquery = new BigQuery({
    projectId: 'bbva-bnpl-pe-mo-project',
    keyFilename: CREDENTIALS_FILE
});

// --- ENRUTAMIENTO DINÁMICO ---
// Esta función construye la URL final basada en el servicio de BigQuery
function getUrlForService(servicio) {
    // Si el servicio en BigQuery es "FullApplicationRT", la URL será:
    // http://localhost:3015/api/v1/events/fullApplicationRT

    // Convertimos la primera letra a minúscula para que coincida con la ruta de tu API
    // "FullApplicationRT" -> "fullApplicationRT"
    const rutaEndpoint = servicio.charAt(0).toLowerCase() + servicio.slice(1);

    return `${POWERCONTROL_BASE_URL}/${rutaEndpoint}`;
}

// --- MANEJO DEL "MARCA-PÁGINAS" ---
function getLastSyncDate() {
    if (fs.existsSync(STATE_FILE)) {
        const data = fs.readFileSync(STATE_FILE);
        return JSON.parse(data).lastSync;
    }
    // Si no existe el archivo, buscamos desde hace 2 horas (en formato UTC)
    const fechaInicial = new Date(Date.now() - 2 * 60 * 60 * 1000);
    return fechaInicial.toISOString().replace('T', ' ').substring(0, 19);
}

function saveLastSyncDate(newDate) {
    fs.writeFileSync(STATE_FILE, JSON.stringify({ lastSync: newDate }));
}

// --- NÚCLEO DEL AGENTE ---
async function processNewEvents() {
    console.log('\n⏳ [AGENTE] Iniciando búsqueda en BigQuery...');
    const lastSync = getLastSyncDate();
    let maxDateProcessed = lastSync;

    const peruTime = new Date(lastSync).toLocaleString('es-PE', { timeZone: 'America/Lima' });
    console.log(`Buscando operaciones posteriores a: ${peruTime} (Hora de Perú)`);

    try {
        const query = `
            SELECT 
                JSON_EXTRACT(extra_data, '$.request') AS payload_request,
                fecha,
                servicio
            FROM 
                \`bbva-bnpl-pe-mo-project.logs_bbva_bnpl_pe.logs_events_bbva\`
            WHERE 
                servicio IN ('FullApplicationRT', 'FullApplicationNRT')
                AND CAST(fecha AS TIMESTAMP) > CAST(@lastSync AS TIMESTAMP)
                AND JSON_EXTRACT(extra_data, '$.request') IS NOT NULL
            ORDER BY 
                CAST(fecha AS TIMESTAMP) ASC
            LIMIT 1000
        `;

        const options = {
            query: query,
            params: { lastSync: lastSync },
        };

        const [rows] = await bigquery.query(options);

        if (rows.length === 0) {
            console.log('✅ [AGENTE] No hay tramas nuevas. Esperando a la siguiente revisión.');
            return;
        }

        console.log(`📦 [AGENTE] Se encontraron ${rows.length} eventos nuevos. Enviando a PowerControl...`);

        // Procesar y enviar uno por uno
        for (const row of rows) {
            const payloadToPowerControl = typeof row.payload_request === 'string'
                ? JSON.parse(row.payload_request)
                : row.payload_request;

            // Decidimos a qué URL enviar usando la nueva función
            const targetUrl = getUrlForService(row.servicio);

            try {
                // Enviar a la URL específica del servicio
                await axios.post(targetUrl, payloadToPowerControl, { // <-- Coma importante aquí
                    headers: {
                        'X-API-Key': 'pc-antifraude-local-key-2026'
                    } // <-- Llave para cerrar los headers
                }); // <-- Llave y paréntesis para cerrar la configuración de axios

                console.log(`  ✔️ Enviado exitosamente a [${row.servicio}]: ${payloadToPowerControl.applicationid}`);

                // Normalización de fecha para evitar error de nanosegundos
                maxDateProcessed = new Date(row.fecha.value || row.fecha).toISOString();
                saveLastSyncDate(maxDateProcessed);

            } catch (postError) {
                console.error(`  ❌ Error al enviar evento ${payloadToPowerControl.applicationid || 'desconocido'} a la ruta ${targetUrl}:`, postError.message);
                break;
            }
        }

        console.log('✅ [AGENTE] Lote terminado.');

    } catch (error) {
        console.error('🚨 [AGENTE] Error crítico al consultar BigQuery:', error.message);
    }
}

// --- PROGRAMADOR ---
cron.schedule('*/2 * * * *', () => {
    processNewEvents();
});

console.log('🚀 Agente PowerControl - Piloto iniciado correctamente.');
console.log('Programado para revisar BigQuery cada 2 minutos. Presiona Ctrl+C para apagarlo.');

// Ejecutar la primera vez inmediatamente al levantar el programa
processNewEvents();