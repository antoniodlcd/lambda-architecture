# Avance del sábado · propuesta de mejora y arquitectura inicial



## 1. Identificación y estado de partida

| Dato                                | Información                                                                                                                                                                                                             |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Nombre                              | `Ángel Antonio de la Cruz Díaz`                                                                                                                                                                                         |
| Repositorio/ruta de trabajo         | `https://github.com/jrruiz68/lambda-architecture.git`                                                                                                                                                                   |
| Rama y commit inicial               | `master` · `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (`a2ca335`)                                                                                                                                                       |
| Sistema operativo y versión         | Windows 11 (`10.0.26300.0`, `AMD64`) · Python `3.12.10` (`venv`) · Docker `29.8.0` / Compose `v5.5.1`                                                                                                                   |
| Agente y forma de acceso            | Antigravity (local). Capacidades comprobadas: lectura de archivos, ejecución en PowerShell y escritura en disco.                                                                                                        |
| Cambios locales previos a conservar | `batch/train_model.py` (sin commit): agrega `skops_trusted_types=["sklearn.tree._tree.Tree"]` en `mlflow.sklearn.log_model`. Conservar también `.env`, `batch/mlflow.db`, `data/raw/100.*` y `pandas==2.2.2` en `venv`. |

## 2. Arquitectura actual antes del cambio

### Vista estática · módulos, responsabilidades e interfaces

```mermaid
flowchart LR
  RAW[("data/raw/100.*")]
  SIM["data_sources/sensor_simulador.py"]
  TRAIN["batch/train_model.py"]
  KAFKA["Kafka (ecg_raw)"]
  MLFLOW["MLflow (model_ecg)"]
  ING["streaming/raw_to_datalake.py"]
  LAKE[("data/datalake/YYYY-MM-DD/raw_ecg.jsonl")]
  SPEED["streaming/anomaly_detector.py"]
  SCHED["batch/scheduler.py -> batch_daily_processor.py"]
  PG[("PostgreSQL (medical_iot)")]
  API["serving/query_api.py (FastAPI)"]
  GRAF["Grafana"]

  RAW -->|"wfdb.rdrecord"| SIM
  RAW -->|"wfdb.rdrecord"| TRAIN
  TRAIN -->|"log_model"| MLFLOW
  SIM -->|"JSON"| KAFKA
  KAFKA -->|"earliest"| ING
  KAFKA -->|"latest"| SPEED
  MLFLOW -->|"load_model"| SPEED
  ING -->|"append"| LAKE
  LAKE -->|"Pandas groupby"| SCHED
  SPEED -->|"INSERT cardiac_anomalies"| PG
  SCHED -->|"UPSERT vitals_daily_batch"| PG
  PG -->|"SELECT"| API
  PG -->|"SQL"| GRAF
```

**Evidencia en archivos/funciones:** `sensor_simulador.py` (`run_sensor`) publica JSON en `ecg_raw`; `raw_to_datalake.py` (`run_datalake_ingestion`) guarda JSONL; `anomaly_detector.py` (`run_anomaly_detector`) infiere con `model_ecg` y escribe en `cardiac_anomalies`; `scheduler.py` ejecuta `batch_daily_processor.py` cada 60s y actualiza `vitals_daily_batch`; `query_api.py` expone `/`, `/realtime`, `/batch`, `/summary` y `/unified/{patient_id}`. Existe también `main_launcher.py` (GUI Tkinter opcional).  
**Pendientes:** `init-kafka` crea el tópico `vital_signs`, pero ningún script actual lo utiliza; `main_launcher.py` no se ha probado en esta sesión.

### Vista física · entornos y despliegue

```mermaid
flowchart TB
  subgraph HOST["Host Windows 11 · Python 3.12.10 (venv)"]
    SCRIPTS["Scripts Python:\nsensor_simulador · raw_to_datalake · anomaly_detector\ntrain_model · scheduler/batch_daily_processor · query_api (:8000)"]
    FS[("Disco local: data/raw · data/datalake · data/postgres · batch/mlruns · mlflow.db")]
  end

  subgraph DOCKER["Docker Desktop (docker-compose.yml)"]
    ZK["zookeeper (:2181)"]
    KF["kafka (:9092)"]
    PG["postgres:15 (:5432)"]
    ML["mlflow (:5001->5000)"]
    GR["grafana (:3000)"]
  end

  SCRIPTS -->|"localhost:9092"| KF
  SCRIPTS -->|"localhost:5001"| ML
  SCRIPTS -->|"localhost:5432"| PG
  GR -->|"postgres:5432"| PG
  KF --- ZK
  PG -.->|"bind mount"| FS
  ML -.->|"bind mount"| FS
```

**Dónde se ejecuta cada elemento y evidencia:** confirmado en vivo con `docker compose up -d` y `docker compose ps`: los 6 contenedores (`zookeeper`, `kafka`, `init-kafka`, `postgres`, `mlflow`, `grafana`) arrancaron en Docker Desktop con los puertos expuestos `9092`, `5432`, `5001` y `3000`. Los scripts Python corren en el host dentro de `venv`.  
**Pendientes:** ninguno para infraestructura base.

### Vista dinámica · recorrido de un escenario existente

**Escenario:** emisión de muestras de `PACIENTE-100` hacia Kafka, bifurcación a Speed/Batch y consulta en `GET /unified/PACIENTE-100`.  
**Resultado esperado:** `query_api.py` combina el historial diario (`vitals_daily_batch`) con las anomalías del día (`cardiac_anomalies`).

```mermaid
sequenceDiagram
  participant SIM as "sensor_simulador.py"
  participant KF as "Kafka (ecg_raw)"
  participant ING as "raw_to_datalake.py"
  participant SPD as "anomaly_detector.py"
  participant BTH as "scheduler / batch_daily_processor"
  participant PG as "PostgreSQL"
  participant API as "query_api.py"

  SIM->>KF: JSON {patient_id, ecg_value, timestamp}
  KF->>ING: Consume (earliest) -> append raw_ecg.jsonl
  KF->>SPD: Consume (latest) -> ventana 100 -> INSERT cardiac_anomalies
  BTH->>PG: Cada 60s lee JSONL -> UPSERT vitals_daily_batch
  API->>PG: GET /unified/PACIENTE-100 (SELECT ambas tablas)
  PG-->>API: Historial batch + alertas de hoy
```

**Evidencia y resultado observado:** se consultó PostgreSQL en vivo usando `serving/query_api.py`: `get_summary()` devolvió `{'status': 'healthy', 'total_anomalies_detected_realtime': 6489, 'total_batch_days_processed': 2}`, y `get_unified_view('PACIENTE-100')` devolvió `2` registros batch (último: `2026-11-07`, `800731` muestras) y `0` alertas hoy (el simulador no corrió hoy).  
**Pendientes:** probar una corrida en vivo de punta a punta hoy si se requiere ver alertas con fecha actual.

## 3. Problema u oportunidad

- **Necesidad concreta:** parametrizar `data_sources/sensor_simulador.py` por línea de comandos (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`).
- **Evidencia observada:** aunque el docstring del archivo indica soporte para varios pacientes en paralelo, `run_sensor(patient_id="PACIENTE-100")` no recibe argumentos CLI, corre en un `while True` infinito sin cierre limpio (`flush`/`close`) y tiene `time.sleep(0.01)` fijo.
- **A quién o qué beneficia:** a quien prueba y demuestra el sistema (testabilidad y repetibilidad).
- **Por qué importa para este proyecto:** el resto del pipeline ya soporta múltiples `patient_id`, pero el emisor obliga a editar código y detener con `Ctrl+C`.
- **Tipo:** Funcionalidad acotada y pruebas (Reto A del manual).

## 4. Propuesta de mejora pequeña

- **Qué sí se cambiará:** agregar `argparse` en `data_sources/sensor_simulador.py`, validar valores inválidos, detener limpiamente al llegar a `--max-samples` (con `flush`/`close` y conteo de envíos), y agregar pruebas unitarias con productor falso en `tests/test_sensor_simulador.py`.
- **Qué queda fuera:** modelo ML (`train_model.py`), `anomaly_detector.py`, capa batch, `query_api.py`, `docker-compose.yml` y `main_launcher.py`.
- **Archivos o componentes que podrían cambiar:** `data_sources/sensor_simulador.py` y `tests/test_sensor_simulador.py`.
- **Interfaces, formatos o responsabilidades que se deben conservar:** esquema JSON `{"patient_id", "ecg_value", "timestamp"}`, tópico por defecto `ecg_raw`, y ejecución sin argumentos idéntica a la actual.
- **Efecto previsto en la vista estática:** sin cambio en responsabilidades ni conexiones; se añade solo la interfaz CLI y un archivo de pruebas.
- **Efecto previsto en la vista física:** sin cambio.
- **Efecto previsto en la vista dinámica:** permite terminar la emisión tras `N` muestras o apuntar a un tópico de prueba sin alterar Speed, Batch ni Serving.
- **Riesgo principal y cómo reducirlo:** romper el arranque por defecto sin argumentos; se mitiga manteniendo los mismos defaults y cubriéndolo con prueba unitaria.

### Criterios de aceptación y comprobación

| Criterio observable | Cómo se comprobará | Entorno requerido | Resultado esperado |
|---|---|---|---|
| Comportamiento por defecto intacto | Prueba unitaria de `parse_args([])` | Windows 11 · Python 3.12 (`venv`) | `PACIENTE-100`, `max_samples=None`, `interval=0.01`, `topic=ecg_raw`. |
| Límite de muestras y multi-paciente | Prueba con productor falso (`--patient-id PACIENTE-200 --max-samples 5 --interval-seconds 0`) | Windows 11 · Python 3.12 (`venv`) | Emite 5 mensajes con `PACIENTE-200`, llama `flush()`/`close()` y termina. |
| Rechazo de argumentos inválidos | Ejecutar con `--max-samples 0` y `--interval-seconds -1` | Windows 11 · Python 3.12 (`venv`) | Error claro y código de salida distinto de 0 sin conectar a Kafka. |
| Entrega real acotada (opcional) | Ejecutar con `--topic ecg_test --max-samples 10` | Python 3.12 + Docker (Kafka `:9092`) | 10 muestras confirmadas en `ecg_test` sin alterar `ecg_raw`. |

## 5. Decisión y pendientes

- **Propuesta sugerida:** Opción 1 — Simulador CLI en `data_sources/sensor_simulador.py` (alternativas posibles: `/health` + `/ready` en `query_api.py`, o rutas portables relativas a la raíz).
- **Motivo de la elección frente a alternativas:** toca un solo módulo, no altera contratos de BD/API y se puede probar tanto con pruebas unitarias como con Kafka real.
- **Pregunta que se resolverá antes de editar código:** confirmar la opción elegida y si se creará una rama nueva (ej. `laboratorio-llm`) conservando el cambio de `batch/train_model.py`.
- **Siguiente acción concreta para la semana 2:** acordar el plan de edición, implementar el CLI y correr `tests/test_sensor_simulador.py` + demo corta en Kafka.
- **Estimación personal de tiempo disponible:** `PENDIENTE` (la mejora está acotada a ~2–3 horas).

## 6. Revisión de este avance

- [x] Confirmé rama, commit y cambios que no debo sobrescribir.
- [x] Las vistas describen el sistema actual con evidencia en código y Docker en ejecución.
- [x] El problema está sustentado en `data_sources/sensor_simulador.py`.
- [x] La propuesta cabe en el tiempo disponible y tiene exclusiones explícitas.
- [x] Sé qué pruebas o comprobaciones usaré y qué contratos deben preservarse.
