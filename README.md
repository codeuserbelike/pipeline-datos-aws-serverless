# Pipeline de Datos Serverless en AWS — Banco Caribe Digital

[![CI](https://github.com/codeuserbelike/pipeline-datos-aws-serverless/actions/workflows/ci.yml/badge.svg)](https://github.com/codeuserbelike/pipeline-datos-aws-serverless/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)
![AWS Serverless](https://img.shields.io/badge/AWS-S3%20%7C%20Lambda%20%7C%20DynamoDB-FF9900?logo=amazonaws&logoColor=white)
![Terraform](https://img.shields.io/badge/IaC-Terraform-7B42BC?logo=terraform&logoColor=white)
![Tests](https://img.shields.io/badge/Tested%20with-moto%20%2B%20pytest-0A9EDC)

Pipeline ETL **orientado a eventos (event-driven)** y **100% serverless** diseñado para procesar lotes de transacciones bancarias digitales (*Banco Caribe Digital*, datos sintéticos), validar calidad de datos, enrutar registros inválidos a cuarentena y calcular KPIs operativos diarios por canal en **Amazon DynamoDB**.

El proyecto está construido para ejecutarse y probarse **100% en local a costo \$0** mediante emulación en memoria con [`moto`](https://docs.getmoto.org/), e incluye la infraestructura completa definida como código (**Terraform HCL**) lista para despliegue en AWS.

---

## Arquitectura Serverless (AWS)

```mermaid
flowchart LR
    RAW["Amazon S3<br/>Bucket Raw (raw/*.json, *.csv)"]
    INGEST["AWS Lambda<br/>ingest_transactions"]
    CURATED["Amazon S3<br/>Curated (year=YYYY/month=MM/day=DD/)"]
    QUAR["Amazon S3<br/>Quarantine (quarantine/*_quarantine.jsonl)"]
    DDB["Amazon DynamoDB<br/>Tabla banking_channel_kpis (PK: channel, SK: tx_date)"]
    QUERY["AWS Lambda<br/>query_kpis (API Gateway GET /kpis)"]
    CLIENT["Consumidor / Dashboard<br/>JSON KPIs"]

    RAW -->|"Evento s3:ObjectCreated:*"| INGEST
    INGEST -->|"Registros validos (JSONL)"| CURATED
    INGEST -->|"Registros invalidos / duplicados"| QUAR
    INGEST -->|"Actualizacion atomica (Decimal)"| DDB
    DDB -->|"Query por PK/SK"| QUERY
    QUERY -->|"HTTP 200 JSON"| CLIENT
```

### Flujo de procesamiento

1. **Ingesta Raw (Amazon S3):** Lotes de transacciones en JSON, JSONL o CSV aterrizan en el prefijo `raw/`.
2. **Validación y Transformación (`lambdas/ingest_transactions/handler.py`):**
   - Verifica esquema obligatorio (`tx_id`, `timestamp`, `channel`, `amount_cop`, `status`, `latency_ms`), tipos, montos estrictamente positivos (`Decimal`), canales válidos (`APP`, `WEB`, `ATM`, `POS`) y latencia no negativa.
   - Deduplica `tx_id` dentro del lote y aplica **idempotencia por archivo** mediante un marcador en S3 (`curated/_processed/*.done`) para proteger contra entregas duplicadas (*at-least-once*) de S3.
   - Escribe los registros limpios en **particiones estilo Hive** (`curated/year=YYYY/month=MM/day=DD/*.jsonl`) listos para Amazon Athena o Glue.
   - Envía registros malformados o duplicados a `quarantine/` junto con la lista exacta de errores (*dead-letter / quarantine pattern*).
   - Actualiza de forma **atómica** los KPIs diarios por canal en DynamoDB (`tx_count`, `failed_count`, `total_amount_cop`, `avg_latency_ms`) usando precisión `Decimal`.
3. **Consulta de KPIs (`lambdas/query_kpis/handler.py`):**
   - Simula un handler de API Gateway (`GET /kpis`, `GET /kpis?channel=APP`, `GET /kpis?channel=APP&date=2026-04-10`).
   - Ejecuta `Query` sobre clave primaria (`channel` + `tx_date`) evitando `Scan` costosos, valida parámetros (HTTP `400` en entradas inválidas) y devuelve JSON limpio con tasa de fallo (`failure_rate_pct`).

---

## Stack Tecnológico

| Capa | Tecnología | Propósito |
|---|---|---|
| **Lenguaje y SDK** | Python 3.14, `boto3` | Handlers de Lambda, validaciones y operaciones AWS |
| **Almacenamiento Data Lake** | Amazon S3 | Zonas `raw/`, `curated/` (Hive-partitioned JSONL) y `quarantine/` |
| **Cómputo Serverless** | AWS Lambda | Ingesta ETL por eventos y endpoint de consulta de KPIs |
| **Base de Datos NoSQL** | Amazon DynamoDB | Agregaciones diarias por canal (`PK=channel`, `SK=tx_date`, `PAY_PER_REQUEST`) |
| **Infraestructura como Código** | Terraform (`>= 1.6`) | Buckets cifrados (SSE-S3), bloqueo de acceso público, IAM *least privilege*, Lambdas y trigger S3 |
| **Testing Local (Costo \$0)** | `moto`, `pytest` | Emulación fiel de S3 y DynamoDB en memoria sin credenciales ni cobros AWS |
| **CI/CD** | GitHub Actions | Ejecución automática de pruebas unitarias/integración y demo E2E en cada push/PR |

---

## Cómo Ejecutar Localmente (Costo \$0 con `moto`)

No necesitas cuenta de AWS ni credenciales reales. Todo corre en memoria con `moto`:

```bash
# 1. Crear y activar entorno virtual
python -m venv .venv

# En Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# En Linux / macOS:
# source .venv/bin/activate

# 2. Instalar dependencias
pip install -r requirements.txt

# 3. Ejecutar la demo end-to-end (S3 -> Lambda Ingest -> S3 Curated/Quarantine + DynamoDB -> Lambda Query)
python scripts/run_local_demo.py

# 4. Ejecutar la suite de pruebas
python -m pytest -v
```

---

## Resultados Reales de la Demo (`reports/demo_output.json`)

Al ejecutar `python scripts/run_local_demo.py`, el pipeline procesa **2 lotes sintéticos** (un archivo JSON para `2026-04-10` y un archivo CSV para `2026-04-11`) con **126 registros totales**, además de simular un reenvío duplicado del primer evento S3:

- **Registros de entrada:** `126`
- **Registros válidos en S3 Curated:** `120` (particionados en `year=2026/month=04/day=10/` y `day=11/`)
- **Registros en S3 Quarantine:** `6` (monto negativo, monto cero, canal inválido `BRANCH`, timestamp inválido, `tx_id` vacío con latencia negativa y `tx_id` duplicado)
- **Eventos S3 duplicados omitidos (idempotencia):** `1`

### KPIs consultados vía `query_kpis` Lambda (`GET /kpis`)

| Fecha | Canal | Transacciones | Fallidas | Tasa de Fallo | Monto Total (COP) | Latencia Prom. (ms) |
|---|---|---:|---:|---:|---:|---:|
| `2026-04-10` | `APP` | 15 | 1 | 6.67% | \$15,435,028.20 | 194.33 |
| `2026-04-10` | `ATM` | 15 | 3 | 20.00% | \$11,013,168.20 | 394.20 |
| `2026-04-10` | `POS` | 15 | 1 | 6.67% | \$8,146,313.76 | 261.20 |
| `2026-04-10` | `WEB` | 15 | 3 | 20.00% | \$28,436,733.48 | 288.00 |
| `2026-04-11` | `APP` | 15 | 0 | 0.00% | \$15,865,933.30 | 190.20 |
| `2026-04-11` | `ATM` | 15 | 0 | 0.00% | \$8,912,284.63 | 416.20 |
| `2026-04-11` | `POS` | 15 | 1 | 6.67% | \$7,323,562.09 | 269.33 |
| `2026-04-11` | `WEB` | 15 | 1 | 6.67% | \$36,643,628.91 | 309.00 |

El reporte completo en JSON (incluyendo las razones exactas de cuarentena y la respuesta filtrada por `channel=APP`) se guarda en [`reports/demo_output.json`](reports/demo_output.json).

---

## Infraestructura como Código (`terraform/`)

El directorio [`terraform/`](terraform/) define toda la infraestructura AWS siguiendo buenas prácticas de seguridad y costos:

- **Amazon S3 (`raw` y `curated`):** Cifrado en reposo **SSE-S3 (`AES256`)** y **Block Public Access** habilitado en ambos buckets.
- **Amazon DynamoDB:** Modo `PAY_PER_REQUEST` (on-demand), cifrado en reposo y *Point-in-Time Recovery* (PITR) activado.
- **IAM (Principio de Mínimo Privilegio):** Roles separados para `ingest_transactions` (lectura solo en `raw/*`, escritura en `curated/*` y `quarantine/*`, `dynamodb:UpdateItem`) y `query_kpis` (solo `dynamodb:Query` de lectura).
- **AWS Lambda + Trigger S3:** Empaquetado automático con `archive_file`, variables de entorno inyectadas y notificación `s3:ObjectCreated:*` filtrada por prefijo `raw/`.

> **Nota de despliegue:** La configuración de Terraform está lista para validar y planificar (`terraform init && terraform validate && terraform plan`) en una cuenta AWS real, pero **no está desplegada en una cuenta productiva de pago** para mantener el proyecto libre de costos.

---

## Estructura del Proyecto

```text
pipeline-datos-aws-serverless/
├── .github/
│   └── workflows/
│       └── ci.yml                       # Pipeline CI: pytest + demo E2E con moto
├── lambdas/
│   ├── ingest_transactions/
│   │   └── handler.py                   # Lambda ETL: valida, particiona, cuarentena y agrega en DynamoDB
│   └── query_kpis/
│       └── handler.py                   # Lambda API Gateway: consulta KPIs en DynamoDB
├── reports/
│   └── demo_output.json                 # Salida generada por la demo local
├── scripts/
│   └── run_local_demo.py                # Runner local E2E con moto (@mock_aws)
├── terraform/
│   ├── main.tf                          # S3, DynamoDB, IAM least-privilege, Lambdas y trigger S3
│   ├── variables.tf                     # Variables configurables por entorno
│   └── outputs.tf                       # ARNs y nombres de recursos aprovisionados
├── tests/
│   └── test_pipeline.py                 # 6 pruebas unitarias y de integración con moto + pytest
├── GUIA_APRENDIZAJE.md                  # Guía de estudio y preparación de entrevistas (AWS Academy)
├── LICENSE                              # Licencia MIT
├── pytest.ini                           # Configuración de pytest
├── README.md                            # Documentación principal
└── requirements.txt                     # Dependencias multiplataforma
```

---

## Nota sobre Datos Sintéticos

Todas las transacciones, montos, latencias y métricas pertenecen a la entidad ficticia **Banco Caribe Digital** y son generadas de manera determinista (`seed=42`) en [`scripts/run_local_demo.py`](scripts/run_local_demo.py). No contienen información real ni datos personales (PII).

---

## Autor y Licencia

Desarrollado por **Orlando Mo Chen** — Estudiante de Ingeniería de Sistemas (Universidad de Cartagena) | *AWS Academy Graduate – Cloud Foundations (2024) & Cloud Developing (2026)*.

Distribuido bajo licencia **MIT** — consulta [`LICENSE`](LICENSE) para más detalles.
