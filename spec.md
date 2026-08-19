Sistema de jobs asíncronos (resiliencia)

**Qué demuestra:** diseño de sistemas resilientes. Retries, backoff exponencial, dead-letter queue,
límites de concurrencia, idempotencia. El dominio: procesador de imágenes o envío de emails.

**Stack:** Go + Redis (colas con BRPOPLPUSH/LMOVE o BullMQ-style simple) + Postgres compartido
(estado de jobs) + front mínimo (o sin front, con endpoint de estado).

**Frontend React (integrado):** tablero de jobs en vivo — lista con estado de cada job
(pending/running/succeeded/failed/dlq), intentos y backoff, botón para encolar jobs y para
marcar un job como "fallará" (para demo del retry → DLQ). Actualiza vía SSE igual que P2. Muestra
que el sistema es resiliente: un job rojo va al DLQ, nunca desaparece.

**Flujo:**
```
POST /jobs (encolar) → Redis queue → workers (concurrentes) → proceso → éxito/fail → retry con backoff → DLQ
```

**Componentes:**
1. **Encolado** — `POST /jobs` crea el job en Postgres (estado `pending`) + lo empuja a la cola Redis
2. **Workers** — consumen, procesan (ej: simular procesamiento de imagen con sleep + éxito/fallo aleatorio
   controlado por el tipo de job), actualizan estado
3. **Retries** — si falla: backoff exponencial (1s, 2s, 4s...) con `Retry-After`, reintentar hasta `max_retries`
4. **Dead-letter queue** — tras agotar retries, el job pasa a `DLQ` (cola + estado en DB), nunca se pierde
5. **Idempotencia** — mismo job no se procesa dos veces (clave de dedupe, `attempt` atómico)
6. **Estado** — `GET /jobs/{id}` devuelve pending/running/succeeded/failed + intentos

**Concurrencia que se ejercita:** worker pool con límite de concurrencia configurable,
operaciones atómicas sobre el estado (Redis Lua o transacción), handling de duplicados, cancellación con context.

**Deploy en Dokploy:**
- Redis compartido (mismo del P2)
- Application → Dockerfile → puerto contenedor `8080`
- Env: `REDIS_URL`, `DATABASE_URL`, `JOB_WORKERS=4`, `MAX_RETRIES=5`

**Criterio "listo para demo":**
- Encolar 20 jobs, ver procesarse en paralelo, uno que falla → retry → DLQ
- `GET /jobs/{id}` mostrando intentos y backoff
- Reintento tras reiniciar el worker (persistencia del estado)
- README + diagrama + demo live

**Mejoras opcionales:** dashboard de jobs en el front, prioridades (colas `high`/`normal`),
rate limiting de procesamiento (no más de X jobs/segundo), métricas de jobs por estado.
