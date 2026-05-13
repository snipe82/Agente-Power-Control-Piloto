# PowerControl Sync Agent - Piloto 🚀

Este repositorio contiene el agente de integración middleware diseñado para conectar la base de datos de logs transaccionales con el motor de evaluación antifraude **PowerControl**.

El agente funciona de manera autónoma, extrayendo tramas en tiempo real o diferido para asegurar que PowerControl reciba el flujo de datos necesario para emitir decisiones de riesgo crediticio.

## ⚙️ Características Principales

* **Extracción Automatizada:** Implementa un programador (`node-cron`) que interroga a Google BigQuery en intervalos de 2 minutos buscando operaciones de crédito recientes.
* **Enrutamiento Dinámico:** Analiza la trama extraída y enruta el *payload* al endpoint correspondiente de PowerControl (`/fullApplicationRT` o `/fullApplicationNRT`) basándose en la naturaleza del servicio.
* **Tolerancia a Duplicados (Bookmarking):** Utiliza un sistema de guardado de estado local (`estado.json`) para registrar la marca de tiempo (Timestamp) de la última transacción procesada con éxito, garantizando que el motor antifraude no evalúe operaciones repetidas en caso de reinicios.
* **Autenticación Híbrida:** * *Google Cloud:* Acceso mediante cuenta de servicio (Service Account).
    * *PowerControl:* Autorización de ingesta mediante validación por `X-API-Key`.