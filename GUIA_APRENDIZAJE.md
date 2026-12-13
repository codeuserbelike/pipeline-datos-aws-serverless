# Guía de Aprendizaje y Preparación de Entrevistas — Pipeline Serverless en AWS

Esta guía conecta cada archivo y decisión técnica del proyecto **`pipeline-datos-aws-serverless`** con tus cursos de **AWS Academy Graduate – Cloud Foundations (2024)** y **AWS Academy Graduate – Cloud Developing (2026)**, para que puedas explicar el proyecto con total seguridad en entrevistas técnicas (como las prácticas de ingeniería de software, analítica y cloud en Bancolombia).

---

## 1. Recorrido Archivo por Archivo

### 1.1 `lambdas/ingest_transactions/handler.py` — El corazón del ETL Serverless

- **Evento S3 (`event["Records"]`):** Cuando un archivo llega al bucket `raw`, S3 invoca la Lambda pasando un JSON con `s3.bucket.name` y `s3.object.key`. Usamos `urllib.parse.unquote_plus` porque S3 codifica espacios y caracteres especiales en la clave del objeto (un detalle clásico de **Cloud Developing**).
- **Soporte multi-formato:** `_parse_raw_payload()` procesa tanto JSON/JSONL como CSV desde el stream `Body.read()` de S3 sin depender de librerías pesadas externas, lo que mantiene el paquete Lambda liviano y reduce los *cold starts*.
- **Validación y Calidad de Datos (`validate_record`):**
  - Verifica campos obligatorios, formato ISO-8601 en `timestamp`, canales permitidos (`APP`, `WEB`, `ATM`, `POS`), estados válidos (`APPROVED`, `FAILED`, `REVERSED`), montos estrictamente positivos y latencia no negativa.
  - Usa `decimal.Decimal` en lugar de `float` para valores monetarios en COP. En banca, los flotantes binarios (`0.1 + 0.2 = 0.30000000000000004`) generan descuadres contables; además, **`boto3` para DynamoDB rechaza `float` nativo de Python** y exige `Decimal`.
- **Particionamiento estilo Hive en S3 (`curated/year=YYYY/month=MM/day=DD/`):**
  - Es el estándar de Data Lakes en AWS. Permite que servicios como **Amazon Athena**, **AWS Glue** o **Amazon Redshift Spectrum** hagan *partition pruning* (leer solo el día consultado en lugar de escanear todo el bucket), reduciendo drásticamente costos y latencia.
- **Patrón Quarantine / Dead-Letter (`quarantine/`):**
  - En lugar de hacer fallar todo el lote por una fila corrupta, el registro malo se aísla en `quarantine/<lote>_quarantine.jsonl` junto con el arreglo `errors` y el `raw_record` original. Así el negocio no pierde las transacciones válidas y el equipo de datos puede auditar y reprocesar los fallos.
- **Idempotencia (S3 *at-least-once delivery*):**
  - En AWS, las notificaciones de S3 garantizan entrega *at-least-once*: en casos excepcionales el mismo evento puede disparar la Lambda dos veces.
  - Para evitar duplicar montos en DynamoDB, verificamos primero si existe un marcador `curated/_processed/<key>.done` vía `head_object`. Si ya existe, la Lambda omite el archivo de forma segura. Además, deduplicamos `tx_id` repetidos dentro del mismo lote.
- **Actualización atómica en DynamoDB (`_update_channel_kpi`):**
  - Usamos `UpdateExpression` con `ADD` para `tx_count`, `failed_count`, `total_amount_cop` y `total_latency_ms`. Así, si llegan varios lotes del mismo día y canal, los totales se acumulan de manera atómica sin condiciones de carrera (*race conditions*).
  - Con `ReturnValues="ALL_NEW"` obtenemos el total acumulado y recalculamos `avg_latency_ms = total_latency_ms / tx_count`, evitando el error matemático de promediar promedios.

### 1.2 `lambdas/query_kpis/handler.py` — API de Consulta sobre DynamoDB

- **Diseño de claves en DynamoDB (`PK = channel`, `SK = tx_date`):**
  - Elegimos `channel` como *Partition Key* y `tx_date` (`YYYY-MM-DD`) como *Sort Key* porque el patrón de acceso principal es consultar la evolución diaria de un canal (`GET /kpis?channel=APP`) o un día específico (`GET /kpis?channel=APP&date=2026-04-10`).
  - Usar el formato ISO `YYYY-MM-DD` en la Sort Key permite ordenar cronológicamente y hacer consultas de rango (`BETWEEN`) si en el futuro se requiere un rango de fechas.
- **`Query` vs `Scan`:**
  - En **Cloud Developing** se enfatiza evitar `Scan` porque lee toda la tabla y consume RCUs innecesariamente. Incluso cuando el usuario pide todos los canales (`GET /kpis`), el handler hace 4 `Query` acotados a los 4 canales conocidos (`APP`, `WEB`, `ATM`, `POS`).
- **Validación de entrada y formato API Gateway Proxy:**
  - Si llega un canal no válido o una fecha mal formada, responde inmediatamente con HTTP `400` y JSON descriptivo sin tocar DynamoDB.

### 1.3 `terraform/main.tf`, `variables.tf`, `outputs.tf` — Infraestructura como Código (IaC)

- **Seguridad por defecto (Cloud Foundations — Shared Responsibility Model):**
  - Los buckets S3 incluyen `aws_s3_bucket_server_side_encryption_configuration` (`AES256` / SSE-S3) y `aws_s3_bucket_public_access_block` con los 4 flags en `true`.
  - DynamoDB tiene cifrado en reposo y *Point-in-Time Recovery* (PITR) habilitados.
- **IAM con Principio de Mínimo Privilegio (*Least Privilege*):**
  - No usamos políticas administradas amplias como `AmazonS3FullAccess` o `AmazonDynamoDBFullAccess`.
  - La Lambda de ingesta tiene su propio rol con permiso únicamente de `s3:GetObject` sobre `raw/*`, `s3:PutObject`/`s3:GetObject` sobre `curated/*` y `quarantine/*`, y `dynamodb:UpdateItem` únicamente sobre el ARN de `banking_channel_kpis`.
  - La Lambda de consulta tiene un rol separado con solo `dynamodb:Query`.
- **Costos bajo control:**
  - DynamoDB usa `billing_mode = "PAY_PER_REQUEST"` (On-Demand), ideal para cargas variables o proyectos sin tráfico constante.
  - `depends_on = [aws_lambda_permission.allow_s3_invoke]` en `aws_s3_bucket_notification` evita el clásico error de Terraform donde S3 intenta configurar la notificación antes de que Lambda autorice a S3 a invocarla.

### 1.4 `scripts/run_local_demo.py` y `tests/test_pipeline.py` — Pruebas AWS sin Costo con `moto`

- **`@mock_aws` de `moto`:** Intercepta las llamadas HTTP de `botocore`/`boto3` en memoria y simula las APIs reales de S3 y DynamoDB.
- Esto permite desarrollar, probar errores de esquema, verificar idempotencia y correr CI en GitHub Actions en menos de 10 segundos y con **\$0 de facturación en AWS**.

---

## 2. Preguntas y Respuestas de Entrevista Técnica (9 Q&As)

### 1. ¿Por qué elegiste una arquitectura serverless (S3 + Lambda + DynamoDB) en lugar de un servidor EC2 o una base relacional RDS?
> Para un pipeline ETL orientado a eventos donde llegan lotes periódicos de transacciones, una arquitectura serverless elimina la administración de servidores, escala automáticamente según el volumen de archivos y cobra solo por milisegundo de ejecución (Lambda) y por operación real (DynamoDB On-Demand). En cambio, EC2 y RDS tendrían costos fijos 24/7 aunque no lleguen archivos.

### 2. ¿Por qué usaste `Decimal` en lugar de `float` para los montos y latencias?
> Dos razones: primero, en sistemas financieros los números de punto flotante binario introducen errores de redondeo inaceptables; segundo, el SDK `boto3` para Amazon DynamoDB requiere explícitamente `decimal.Decimal` para atributos numéricos y lanza un `TypeError` si intentas guardar un `float` de Python.

### 3. ¿Cómo manejas la calidad de datos cuando un lote trae filas corruptas?
> Aplico el patrón de **cuarentena (dead-letter)**. Cada fila pasa por `validate_record()`: las válidas siguen hacia el bucket `curated/` y alimentan DynamoDB, mientras que las inválidas (montos negativos, canales desconocidos, timestamps rotos o duplicados) se escriben en `quarantine/` junto con la lista exacta de errores y el registro crudo original. Así no se detiene la operación por un registro defectuoso y queda trazabilidad completa para auditoría.

### 4. ¿Qué pasa si S3 dispara el mismo evento `ObjectCreated` dos veces? ¿Se duplicarían los montos en DynamoDB?
> No. Como las notificaciones de S3 tienen entrega *at-least-once*, implementé idempotencia en dos niveles: dentro del lote deduplico `tx_id` en memoria, y a nivel de archivo verifico un marcador en S3 (`curated/_processed/<key>.done`) antes de procesar. Si el evento llega repetido, la Lambda detecta el marcador y omite el reprocesamiento sin volver a sumar en DynamoDB.

### 5. ¿Cómo diseñaste la clave primaria de DynamoDB y por qué?
> Usé una clave compuesta: `channel` como *Partition Key* y `tx_date` (`YYYY-MM-DD`) como *Sort Key*. Esto alinea la tabla con el patrón de consulta real (`GET /kpis?channel=APP` o por canal y fecha) usando operaciones `Query` eficientes en lugar de `Scan`, y permite futuras consultas por rango de fechas gracias al orden lexicográfico de ISO-8601.

### 6. ¿Por qué calculas `avg_latency_ms` usando `total_latency_ms` y `tx_count` acumulados en lugar de promediar el promedio anterior con el nuevo?
> Porque promediar promedios de lotes con distinto tamaño produce un resultado matemáticamente incorrecto. Al acumular `tx_count` y `total_latency_ms` de forma atómica con `ADD` y luego dividir usando `ReturnValues="ALL_NEW"`, el promedio diario siempre es exacto sin importar en cuántos lotes lleguen las transacciones del día.

### 7. ¿Por qué particionas el bucket `curated/` con el formato `year=YYYY/month=MM/day=DD/`?
> Es el formato de particionamiento estilo Hive compatible de forma nativa con AWS Glue, Amazon Athena y Spark. Permite hacer *partition pruning*: si un analista consulta solo el 10 de abril, el motor lee únicamente ese prefijo en S3 en lugar de escanear meses de historial, ahorrando tiempo y dinero.

### 8. ¿Cómo aplicaste seguridad y el principio de mínimo privilegio en Terraform?
> En S3 habilité cifrado SSE-S3 (`AES256`) y bloqueé todo acceso público (`aws_s3_bucket_public_access_block`). En IAM creé dos roles independientes: `ingest_transactions` solo puede leer `raw/*`, escribir en `curated/*` y `quarantine/*`, y hacer `dynamodb:UpdateItem` en la tabla de KPIs; `query_kpis` solo tiene `dynamodb:Query` de lectura. Ninguna Lambda tiene permisos de borrado ni comodines `*` sobre recursos.

### 9. ¿Cómo pruebas código de AWS en CI/CD sin pagar por recursos reales ni exponer credenciales?
> Utilizo `moto` (`@mock_aws`) integrado con `pytest`. `moto` emula los endpoints de S3 y DynamoDB en memoria dentro del mismo proceso de Python, usando el mismo código `boto3` de producción sin mocks manuales frágiles. Así cada push en GitHub Actions ejecuta todas las pruebas unitarias, de integración y la demo completa en segundos y con costo cero.
