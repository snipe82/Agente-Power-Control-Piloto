const { BigQuery } = require('@google-cloud/bigquery');
const axios = require('axios');
const cron = require('node-cron');
const fs = require('fs');

// ============================================================================
// 🛠️ CONFIGURACIÓN Y UTILIDADES
// ============================================================================

// Pausa táctica para evadir el firewall del servidor (150 peticiones / 15 seg)
const delay = ms => new Promise(res => setTimeout(res, ms));

const STATE_FILE = './estado.json';
const CREDENTIALS_FILE = './credenciales.json';
const MERCHANTS_ALERTED_FILE = './comercios_alertados.json';
const API_KEY = 'pc-antifraude-local-key-2026';

// URLs de PowerControl (Local)
const POWERCONTROL_BASE_URL = 'http://localhost:3015/api/v1/events';
const POWERCONTROL_MANUAL_ALERT_URL = 'http://localhost:3015/api/v1/events/manual-alert';

// Inicializar conexión con GCP
const bigquery = new BigQuery({
    projectId: 'bbva-bnpl-pe-mo-project',
    keyFilename: CREDENTIALS_FILE
});

// Enrutamiento dinámico para eventos RT y NRT
function getUrlForService(servicio) {
    const rutaEndpoint = servicio.charAt(0).toLowerCase() + servicio.slice(1);
    return `${POWERCONTROL_BASE_URL}/${rutaEndpoint}`;
}

// ============================================================================
// 🔖 GESTIÓN DEL ESTADO Y MEMORIA ANTI-DUPLICADOS
// ============================================================================

// --- Eventos RT/NRT (Marca-páginas) ---
function getLastSyncDate() {
    if (fs.existsSync(STATE_FILE)) {
        const data = fs.readFileSync(STATE_FILE);
        return JSON.parse(data).lastSync;
    }
    const fechaInicial = new Date(Date.now() - 2 * 60 * 60 * 1000);
    return fechaInicial.toISOString().replace('T', ' ').substring(0, 19);
}

function saveLastSyncDate(newDate) {
    fs.writeFileSync(STATE_FILE, JSON.stringify({ lastSync: newDate }));
}

// --- Alertas Diarias (Lista Negra de Comercios) ---
function getAlertedMerchants() {
    if (fs.existsSync(MERCHANTS_ALERTED_FILE)) {
        const data = fs.readFileSync(MERCHANTS_ALERTED_FILE);
        return JSON.parse(data);
    }
    return [];
}

function saveAlertedMerchant(merchantId) {
    const alerted = getAlertedMerchants();
    if (!alerted.includes(merchantId)) {
        alerted.push(merchantId);
        // Guardamos con formato legible
        fs.writeFileSync(MERCHANTS_ALERTED_FILE, JSON.stringify(alerted, null, 2));
    }
}

// ============================================================================
// 📦 NÚCLEO 1: EXTRACCIÓN DE EVENTOS TRANSACCIONALES (CADA 2 MIN)
// ============================================================================

async function processNewEvents() {
    console.log('\n⏳ [AGENTE-EVENTOS] Iniciando búsqueda en BigQuery...');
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

        const [rows] = await bigquery.query({ query: query, params: { lastSync: lastSync } });

        if (rows.length === 0) {
            console.log('✅ [AGENTE-EVENTOS] No hay tramas nuevas. Esperando a la siguiente revisión.');
            return;
        }

        console.log(`📦 [AGENTE-EVENTOS] Se encontraron ${rows.length} eventos nuevos. Procesando...`);

        for (const row of rows) {
            const payloadToPowerControl = typeof row.payload_request === 'string'
                ? JSON.parse(row.payload_request)
                : row.payload_request;

            const targetUrl = getUrlForService(row.servicio);

            try {
                await axios.post(targetUrl, payloadToPowerControl, { 
                    headers: { 'x-api-key': API_KEY } 
                }); 

                console.log(`  ✔️ Enviado a [${row.servicio}]: ${payloadToPowerControl.applicationid}`);

                maxDateProcessed = new Date(row.fecha.value || row.fecha).toISOString();
                saveLastSyncDate(maxDateProcessed);

                await delay(150); // Muro de contención Firewall

            } catch (postError) {
                console.error(`  ❌ Error al enviar evento a ${targetUrl}:`, postError.message);
                break; // Detenemos el lote en caso de error del servidor
            }
        }
        console.log('✅ [AGENTE-EVENTOS] Lote terminado.');

    } catch (error) {
        console.error('🚨 [AGENTE-EVENTOS] Error crítico en BigQuery:', error.message);
    }
}

// ============================================================================
// 🚨 NÚCLEO 2: ALERTAS MANUALES DE IMPAGO (DIARIO)
// ============================================================================

async function processDailyAlerts() {
    console.log('\n🚨 [AGENTE-ALERTAS] Iniciando revisión diaria de COMERCIOS CON IMPAGOS...');

    try {
        const query = `
            SELECT 
                pl.merchant_id AS customer_id, 
                m.display_name,
                COUNT(*) AS total_creditos,
                COUNTIF(c.status = 'disabled') AS creditos_disabled,
                ROUND(COUNTIF(c.status = 'disabled') * 100.0 / COUNT(*), 2) AS porcentaje_impagos
            FROM 
                \`bbva-bnpl-pe-mo-project.rds_bbva.loan\` l 
            INNER JOIN 
                \`bbva-bnpl-pe-mo-project.rds_bbva.pre_loan\` pl 
                ON pl.id = l.pre_loan_id 
            INNER JOIN 
                \`bbva-bnpl-pe-mo-project.rds_bbva.customer\` c 
                ON c.id = pl.customer_id
            INNER JOIN 
                \`bbva-bnpl-pe-mo-project.rds_bbva.merchant\` m
                ON pl.merchant_id = m.id  
            WHERE 
                l.created_at <= TIMESTAMP(DATETIME_SUB(CURRENT_DATETIME('America/Lima'), INTERVAL 1 MONTH))
            GROUP BY 
                pl.merchant_id, 
                m.display_name
            HAVING 
                ROUND(COUNTIF(c.status = 'disabled') * 100.0 / COUNT(*), 2) > 80 
                AND COUNTIF(c.status = 'disabled') > 5
            ORDER BY 
                porcentaje_impagos DESC;
        `;

        const [rows] = await bigquery.query({ query: query });

        if (rows.length === 0) {
            console.log('✅ [AGENTE-ALERTAS] Cero resultados. Ningún comercio supera las reglas de riesgo.');
            return;
        }

        const alertedMerchants = getAlertedMerchants();
        
        // Filtramos solo los que NO hemos alertado antes
        const comerciosNuevos = rows.filter(row => !alertedMerchants.includes(row.customer_id));

        if (comerciosNuevos.length === 0) {
            console.log(`✅ [AGENTE-ALERTAS] Hay ${rows.length} comercios en riesgo, pero todos fueron alertados previamente. No se enviarán duplicados.`);
            return;
        }

        console.log(`⚠️ [AGENTE-ALERTAS] Se detectaron ${comerciosNuevos.length} NUEVOS comercios con impagos. Inyectando alertas...`);

        for (const row of comerciosNuevos) {
            const comentarioDetallado = `COMERCIO CON IMPAGOS: El comercio "${row.display_name}" ha superado el límite de riesgo. Presenta un ${row.porcentaje_impagos}% de clientes deshabilitados (${row.creditos_disabled} créditos vencidos de un total de ${row.total_creditos} evaluados). Alerta automática vía Agente Node.`;

            const alertPayload = {
                customer_id: row.customer_id, 
                application_id: null, 
                review_comment: comentarioDetallado,
                severity: "HIGH"
            };

            try {
                const response = await axios.post(POWERCONTROL_MANUAL_ALERT_URL, alertPayload, {
                    headers: {
                        'Content-Type': 'application/json',
                        'x-api-key': API_KEY
                    }
                });

                console.log(`  ✔️ Alerta insertada [IN_REVIEW] para ${row.display_name} | ID: ${response.data.data.alert_id}`);
                
                // Si la API lo aceptó, lo guardamos en la memoria para que nunca más se repita
                saveAlertedMerchant(row.customer_id);

                await delay(150); // Muro de contención Firewall

            } catch (postError) {
                const serverMsg = postError.response?.data?.message || postError.response?.data?.error || postError.message;
                console.error(`  ❌ Error al crear alerta para ${row.display_name}:`, serverMsg);
            }
        }
        console.log('✅ [AGENTE-ALERTAS] Revisión diaria terminada con éxito.');

    } catch (error) {
        console.error('🚨 [AGENTE-ALERTAS] Error crítico consultando impagos:', error.message);
    }
}

// ============================================================================
// ⏱️ PROGRAMADORES (CRON JOBS)
// ============================================================================

// 1. Ingesta Transaccional: Ejecutar cada 2 minutos
cron.schedule('*/2 * * * *', () => {
    processNewEvents();
});

// 2. Alertas de Impago: Ejecutar todos los días a la medianoche (Hora Perú)
cron.schedule('0 0 * * *', () => {
    processDailyAlerts();
}, {
    scheduled: true,
    timezone: "America/Lima"
});

console.log('🚀 Sistema Agente PowerControl [PILOTO] iniciado.');
console.log(' - Ingesta RT/NRT: Activa (Cada 2 min).');
console.log(' - Revisión Impagos: Activa (Diario a las 00:00 - Hora Lima).');
console.log('Presiona Ctrl+C para detener la ejecución.');

// Arranque inicial automático (Solo levanta eventos RT/NRT para no duplicar la alerta diaria)
processNewEvents();