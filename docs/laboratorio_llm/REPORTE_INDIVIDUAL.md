# Reporte individual de mejora arquitectónica con apoyo de un LLM

## 1. Datos de identificación y versión evaluada

| Dato | Información |
|---|---|
| Nombre de quien entrega | `PENDIENTE` |
| Grupo y equipo, si aplica | `PENDIENTE` |
| Repositorio o copia evaluada | `https://github.com/jrruiz68/lambda-architecture.git` (`Arquitectura Lambda Pura/lambda-architecture`) |
| Rama | `laboratorio-llm` |
| Commit inicial | `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (`a2ca335`, 2026-09-08) |
| Commit final (código y pruebas) | `df5ddb91c3488904ca92daaa106e5097474590d8` (`df5ddb9`, 2026-12-04) |
| Fecha de elaboración | `2026-12-04` |
| Agente/modelo y forma de acceso | Antigravity (local sobre workspace Windows con lectura, edición y terminal PowerShell) |
| Sistema operativo usado | Windows 11 (`Microsoft Windows NT 10.0.26300.0`, `AMD64`), Python `3.12.10` (`venv`), Docker `29.8.0` / Compose `v5.5.1` |

## 2. Resumen ejecutivo

- **Necesidad o problema observado:** `data_sources/sensor_simulador.py` declaraba soporte multi-paciente, pero tenía `PACIENTE-100`, intervalo `0.01s` y un bucle infinito `while True` fijos, sin argumentos CLI ni cierre limpio del productor Kafka (`flush`/`close`).
- **Mejora propuesta e implementada:** se añadieron argumentos CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`) con validación previa en `data_sources/sensor_simulador.py`, conteo de muestras intentadas/confirmadas/fallidas, cierre limpio de recursos y 6 pruebas unitarias en `tests/test_sensor_simulador.py`.
- **Resultado comprobado:** las 6 pruebas unitarias (`unittest`) pasaron en `0.002s` verificando defaults, validaciones, envío acotado para dos pacientes distintos (`PACIENTE-200` y `PACIENTE-300`), `flush()`/`close()` y manejo de fallos simulados; además, ejecutar `--max-samples 0` por CLI devolvió error claro con `EXIT_CODE=2`.
- **Limitación más importante:** la entrega real al broker Kafka en `localhost:9092` quedó como `NO PROBADO` en la corrida final porque el puerto `9092` no estaba activo (timeout). Las pruebas con productor falso validan la lógica del simulador, pero no sustituyen una prueba de integración contra Kafka real.

## 3. Estado inicial y alcance

### 3.1 Estado del proyecto antes de intervenir

- **Commit y rama de partida:** rama `master` en `a2ca335` (*"Correcion en Readme"*). Se creó la rama `laboratorio-llm` para trabajar de forma aislada.
- **Cambios locales previos que se conservaron:** `batch/train_model.py` (respaldado en el commit `9553213` con `skops_trusted_types=["sklearn.tree._tree.Tree"]`), además de archivos locales no versionados (`.env`, `batch/mlflow.db`, `data/raw/100.*`, `pandas==2.2.2` en `venv`).
- **Entorno donde se inspeccionó y ejecutó:** Windows 11 (`AMD64`), `venv\Scripts\python.exe` (`3.12.10`), Docker Desktop `29.8.0` (verificado en el avance del 21 de noviembre con los 6 contenedores activos y consultas vivas a PostgreSQL).
- **Comportamiento inicial que se observó:** `python data_sources/sensor_simulador.py` solo emitía `PACIENTE-100` hacia `ecg_raw` de forma indefinida hasta presionar `Ctrl+C`.

### 3.2 Alcance de la mejora

- **Problema y evidencia:** en `data_sources/sensor_simulador.py` (versión `a2ca335`), `run_sensor(patient_id="PACIENTE-100")` no aceptaba flags CLI, no tenía límite de muestras ni llamaba a `producer.flush()`/`producer.close()`.
- **Persona, proceso o calidad beneficiada:** desarrolladores/estudiantes que ejecutan pruebas y demostraciones (mejora en **testabilidad** y **repetibilidad**).
- **Qué sí incluye:** parseo y validación CLI (`argparse`), envío acotado con cierre limpio, conteo de intentadas/confirmadas/fallidas, inyección opcional de `producer`/`signals` para pruebas y suite en `tests/test_sensor_simulador.py`.
- **Qué queda fuera:** `batch/train_model.py`, `streaming/anomaly_detector.py`, `streaming/raw_to_datalake.py`, `batch/batch_daily_processor.py`, `batch/scheduler.py`, `serving/query_api.py`, `docker-compose.yml` y `main_launcher.py`.
- **Criterios de aceptación definidos antes de implementar:**
  1. Sin argumentos, el simulador conserva los valores por defecto (`PACIENTE-100`, `max_samples=None`, `interval_seconds=0.01`, `topic=ecg_raw`).
  2. Permite ejecutar dos pacientes distintos con límite de muestras sin editar código, terminando limpiamente (`flush()`/`close()`).
  3. Argumentos inválidos producen mensaje claro y código de salida distinto de `0` sin intentar conectar a Kafka.
  4. Distingue muestras intentadas, envíos confirmados y fallos.

### 3.3 Decisión de diseño

| Alternativa considerada | Ventaja | Costo o riesgo | Decisión |
|---|---|---|---|
| **A. Simulador CLI (`sensor_simulador.py`)** | Toca un solo módulo productivo, no altera BD/API y es 100% testeable con `unittest` y productor falso. | No resuelve fallos de observabilidad en la API ni rutas relativas en otros scripts. | **Elegida:** cumple el objetivo de mejora pequeña, verificable y sin alterar la arquitectura. |
| **B. Endpoints `/health` y `/ready` (`query_api.py`)** | Mejora observabilidad HTTP y manejo de timeouts hacia PostgreSQL. | Requiere mockear `psycopg2` y revisar contratos HTTP en varios endpoints. | **Descartada** para esta iteración por priorizar el punto de entrada del pipeline. |
| **C. Portabilidad de rutas relativas** | Permite ejecutar scripts desde cualquier directorio. | Toca varios archivos en distintas capas a la vez. | **Descartada** para mantener el cambio acotado a una sola capa. |

**Decisión final:** se implementó la **Alternativa A** en `data_sources/sensor_simulador.py` + `tests/test_sensor_simulador.py`.  
**Contratos o límites que se debían preservar:** formato JSON `{"patient_id", "ecg_value", "timestamp"}`, tópico por defecto `ecg_raw`, comportamiento continuo cuando no se pasan opciones, y rol exclusivo de productor hacia Kafka.

## 4. Arquitectura antes y después

Las tres vistas corresponden a la versión final en la rama `laboratorio-llm` (commit `df5ddb9`).

### 4.1 Vista estática: componentes y dependencias

```mermaid
flowchart LR
  RAW[("data/raw/100.*")]
  SIM["data_sources/sensor_simulador.py\n(parse_args, run_sensor)"]
  TEST["tests/test_sensor_simulador.py\n(FakeProducer / unittest)"]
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
  TEST -.->|"prueba unitaria"| SIM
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

| Elemento del diagrama | Responsabilidad observada | Archivo, función o configuración | Cambio realizado |
|---|---|---|---|
| `sensor_simulador.py` | Leer ECG y publicar telemetría JSON a Kafka | `data_sources/sensor_simulador.py` (`parse_args`, `create_producer`, `load_signals`, `run_sensor`) | **Sí:** soporte CLI, validaciones, conteo de envíos y cierre limpio. |
| `test_sensor_simulador.py` | Verificar parseo, límites, cierre y manejo de fallos | `tests/test_sensor_simulador.py` (`TestSensorSimulador`) | **Sí (nuevo):** 6 pruebas unitarias con `FakeProducer`. |
| `train_model.py` | Entrenar y registrar `model_ecg` en MLflow | `batch/train_model.py` (`train`) | **Conservado:** cambio previo (`skops_trusted_types`) en commit `9553213`. |
| Resto de capas (Ingesta, Speed, Batch, Serving, Grafana) | Persistencia inmutable, inferencia, agregación y consulta | `streaming/*`, `batch/*`, `serving/query_api.py`, `docker-compose.yml` | **No:** sin modificaciones. |

**Descripción y evidencia:** las relaciones entre capas no cambiaron; la mejora se encapsula dentro del componente productor `sensor_simulador.py` y su suite de pruebas aislada `tests/test_sensor_simulador.py`.

### 4.2 Vista física: despliegue y entorno de ejecución

```mermaid
flowchart TB
  subgraph HOST["Host Windows 11 (AMD64) · Python 3.12.10 (venv)"]
    SCRIPTS["Scripts Python:\nsensor_simulador.py · raw_to_datalake.py · anomaly_detector.py\ntrain_model.py · scheduler.py / batch_daily_processor.py · query_api.py (:8000)"]
    TESTS["Pruebas: unittest (tests/test_sensor_simulador.py)"]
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

| Nodo o entorno | Elementos que ejecuta/aloja | Tecnología y versión confirmadas | Evidencia o estado |
|---|---|---|---|
| Host Windows 11 (`AMD64`) | Scripts Python y pruebas `unittest` | Python `3.12.10` (`venv`) | Confirmado en ejecución (`Ran 6 tests in 0.002s`, `OK`). |
| Docker Desktop (`docker-compose.yml`) | `zookeeper`, `kafka`, `init-kafka`, `postgres`, `mlflow`, `grafana` | Docker `29.8.0` / Compose `v5.5.1` | Verificado en vivo el 2026-11-21 (`docker compose ps`); detenido en la corrida final del 2026-12-04 (puerto `9092` timeout). |

**Descripción y evidencia:** la mejora no altera ningún nodo, puerto ni contenedor; las pruebas unitarias corren exclusivamente en el host local dentro de `venv`.

### 4.3 Vista dinámica: escenario en tiempo de ejecución

**Escenario elegido:** ejecución acotada del simulador con argumentos CLI (`--patient-id PACIENTE-200 --max-samples 5 --interval-seconds 0 --topic ecg_test`) y cierre limpio (verificado mediante `FakeProducer`).  
**Resultado esperado:** valida argumentos, emite exactamente 5 mensajes JSON con `PACIENTE-200`, confirma cada entrega, ejecuta `flush()` y `close()`, e imprime el resumen final.  
**Resultado observado:** se emitieron 5 muestras intentadas, 5 confirmadas y 0 fallidas; `flushed=True` y `closed=True`; el proceso terminó automáticamente al llegar al límite.

```mermaid
sequenceDiagram
  participant CLI as "Usuario / Test"
  participant SIM as "sensor_simulador.py"
  participant PROD as "Producer (Kafka / FakeProducer)"

  CLI->>SIM: parse_args(--patient-id PACIENTE-200 --max-samples 5 --topic ecg_test)
  SIM->>SIM: Valida argumentos (falla con exit code 2 si son inválidos)
  loop 5 muestras
    SIM->>PROD: send(topic, {patient_id, ecg_value, timestamp})
    PROD-->>SIM: Future.get(timeout=10) -> confirmación / error
  end
  SIM->>PROD: flush() y close()
  SIM-->>CLI: Resumen (intentadas=5, confirmadas=5, fallidas=0)
```

**Descripción y evidencia por paso:** confirmado en `tests/test_sensor_simulador.py` (`test_bounded_send_two_distinct_patients_and_cleanup` y `test_distinguishes_attempted_confirmed_and_failed`) y en la invocación CLI con `--max-samples 0` (`EXIT_CODE=2`).

### 4.4 Correspondencia y efecto de la mejora

| Elemento o relación modificada | Vista estática | Vista física | Vista dinámica | Evidencia en código/prueba |
|---|---|---|---|---|
| `data_sources/sensor_simulador.py` | Agrega interfaz CLI (`parse_args`) y helpers sin cambiar conexiones hacia Kafka. | Sin cambio (corre en el mismo host `venv`). | Permite ejecución acotada con confirmación por envío y cierre limpio (`flush`/`close`). | Commit `df5ddb9`; `unittest` (6/6 `OK`). |
| `tests/test_sensor_simulador.py` | Nuevo módulo de pruebas desacoplado. | Corre en host local sin requerir Docker. | Ejercita el escenario acotado y de fallos con `FakeProducer`. | `.\venv\Scripts\python.exe -m unittest discover -s tests -v`. |

**Coherencia entre las vistas:** todos los nombres de archivos, funciones, puertos y tópicos coinciden entre los tres diagramas y el repositorio en el commit `df5ddb9`.  
**Pendientes o inferencias:** la entrega real a un tópico de prueba (`ecg_test`) en Kafka vivo quedó `NO PROBADO` el 2026-12-04 porque Docker/Kafka no estaba corriendo en ese momento; se comprueba arrancando `docker compose up -d` y ejecutando el comando documentado en la Sección 8.

## 5. Implementación y cuidado de la arquitectura

### 5.1 Cambios realizados

| Archivo | Cambio realizado | Razón | Efecto arquitectónico esperado |
|---|---|---|---|
| `data_sources/sensor_simulador.py` | Agregados `parse_args`, `create_producer`, `load_signals`, validación de parámetros, envío acotado con confirmación, conteo de resultados y `flush()`/`close()` en `finally`. | Permitir pruebas repetibles y multi-paciente sin editar código ni depender de `Ctrl+C`. | Conserva la responsabilidad de fuente de datos y el contrato JSON; no afecta Speed, Batch ni Serving. |
| `tests/test_sensor_simulador.py` | 6 pruebas unitarias con `FakeProducer` y `FakeFuture`. | Verificar automáticamente defaults, validaciones, límite de muestras, multi-paciente y conteo de fallos. | Aumenta testabilidad sin agregar dependencias externas. |

- **Responsabilidad que se mantuvo:** `sensor_simulador.py` sigue leyendo el dataset MIT-BIH y produciendo mensajes JSON a Kafka; no accede a PostgreSQL ni al Data Lake.
- **Interfaces/formato/configuración que se conservaron:** payload `{"patient_id", "ecg_value", "timestamp"}`, variables de entorno `KAFKA_BROKER` y `KAFKA_TOPIC_RAW`, y ejecución por defecto sin flags.
- **Cambios descartados por quedar fuera de alcance:** migración a Kappa, TimescaleDB, Parquet/DuckDB, cambios en `query_api.py` y `docker-compose.yml`.
- **Revisión del diff:** se verificó con `git status` y `git log` que el cambio previo en `batch/train_model.py` quedó aislado en el commit `9553213` y que los cambios de la mejora solo tocan `data_sources/sensor_simulador.py` y `tests/test_sensor_simulador.py` (`df5ddb9`).

### 5.2 Pruebas y comprobaciones

| Comando o paso reproducible | Entorno | Resultado esperado | Resultado observado | Evidencia/archivo | Estado |
|---|---|---|---|---|---|
| `.\venv\Scripts\python.exe -m unittest discover -s tests -v` (pruebas unitarias) | Windows 11 · Python `3.12.10` (`venv`, sin Docker) | 6 pruebas pasan (`OK`). | `Ran 6 tests in 0.002s` · `OK` (defaults, validaciones, `PACIENTE-200`, `PACIENTE-300`, `flush`/`close`, y conteo `intentadas=5, confirmadas=3, fallidas=2`). | `tests/test_sensor_simulador.py` | **PASA** |
| `.\venv\Scripts\python.exe data_sources\sensor_simulador.py --max-samples 0` (CLI manual) | Windows 11 · Python `3.12.10` (`venv`) | Error claro y código de salida != 0 sin conectar a Kafka. | `sensor_simulador.py: error: --max-samples debe ser un entero mayor a 0.` · `EXIT_CODE=2`. | Salida de PowerShell | **PASA** |
| Comprobación de puerto Kafka `localhost:9092` y demo con `--topic ecg_test --max-samples 10` (integración) | Windows 11 · Docker Desktop | 10 mensajes confirmados en Kafka real (`ecg_test`). | `TimeoutError: timed out` en puerto `9092` (Docker apagado en esta corrida). | Comprobación socket TCP `9092` | **NO PROBADO** |

### 5.3 Portabilidad y diferencias entre sistemas operativos

No se realizaron cambios de portabilidad en esta iteración. El comportamiento se comprobó únicamente en **Windows 11 (`10.0.26300.0`, `AMD64`)** con Python `3.12.10` (`venv`). No se probó en Linux ni macOS.

## 6. Uso del agente de LLM

| Tarea solicitada | Qué contexto/instrucción le diste | Qué generó o modificó | Qué verificaste y qué corregiste |
|---|---|---|---|
| Exploración inicial y `AVANCE_SABADO.md` | Paquete `Kit_Lambda_LLM_UAZ.zip`, verificación de Git/Docker y plantilla `AVANCE_SABADO.md`. | Creó `docs/laboratorio_llm/AVANCE_SABADO.md` con vistas iniciales y propuesta. | Se pidió acortar el texto y re-verificar con Docker abierto (`docker compose up -d` + consulta real a PostgreSQL). |
| Revisión de alcance y plan | Solicitud de plan acotado solo para Opción 1 antes de editar código. | Plan de 2 archivos (`sensor_simulador.py` + `test_sensor_simulador.py`) y lista de 4 commits atómicos. | Se descartaron cambios grandes (Kappa, TimescaleDB, Parquet) por salirse del alcance de la práctica. |
| Implementación, pruebas y reporte | Autorización explícita para ejecutar el plan sobre la rama `laboratorio-llm`. | Commits `9553213`, `ceb0a93`, `df5ddb9` y borrador de `REPORTE_INDIVIDUAL.md`. | Se comprobó ejecución real de 6 pruebas unitarias, `EXIT_CODE=2` en CLI y declaración honesta de Kafka `NO PROBADO`. |

- **Una sugerencia del agente que acepté:** inyectar `producer` y `signals` opcionales en `run_sensor` para probar con `FakeProducer` usando `unittest` sin instalar dependencias extra.
- **Una sugerencia que adapté o rechacé:** rechacé implementar las mejoras mayores de arquitectura (Kappa, TimescaleDB, Parquet/DuckDB) porque rompían el límite de alcance de la práctica; además pedí reducir la extensión del avance inicial.
- **Cómo comprobé que el agente trabajó sobre mi repositorio y versión:** reportó exactamente el commit `a2ca335`, mi modificación local previa en `batch/train_model.py` (`skops_trusted_types`) y los resultados reales de `get_summary()` contra mi PostgreSQL local.
- **Información que no se compartió con el agente:** no se imprimieron ni versionaron valores reales de `.env` ni credenciales externas.

## 7. Reflexión individual

> *(Nota: revisa y personaliza estas respuestas con tus propias palabras antes de entregar).*

1. **¿Qué entendiste sobre la arquitectura que no tenías claro antes?** Que mantener dos pipelines separados en Lambda implica cuidar los contratos de entrada y salida (como el JSON de `ecg_raw`) y que la Speed Layer y la Batch Layer pueden fallar o probarse de forma independiente si se desacoplan bien.
2. **¿Qué decisión de diseño tomaste o defendiste personalmente?** Acotar la mejora únicamente a parametrizar `sensor_simulador.py` por CLI (Opción 1) y separar mi cambio previo de `batch/train_model.py` en su propio commit, descartando rediseños grandes que rompían el alcance.
3. **¿Qué evidencia te permite decir que la mejora funciona o qué te impide afirmarlo todavía?** Las 6 pruebas unitarias en `tests/test_sensor_simulador.py` (`OK` en `0.002s`) y la validación CLI (`EXIT_CODE=2`) prueban el parseo, los límites y el cierre limpio; sin embargo, no puedo afirmar la entrega real a Kafka en esta corrida final hasta levantar Docker y correr la demo contra `ecg_test`.
4. **¿Qué límite o riesgo arquitectónico revisarías en una siguiente iteración?** El envío sin `key=patient_id` en Kafka y las escrituras 1-a-1 en PostgreSQL desde `anomaly_detector.py`, además de agregar `/health` y `/ready` en `serving/query_api.py`.
5. **¿Qué harías distinto al trabajar con un agente la próxima vez?** Definir desde el inicio el nivel de detalle deseado y pedir siempre el plan de archivos y commits antes de generar documentación extensa.

## 8. Reproducción y archivos de entrega

1. **Prerrequisitos:** Windows 11 con Python `3.12.10` en `venv` (y Docker Desktop solo si deseas correr la demo opcional contra Kafka).
2. **Directorio de trabajo:** raíz del repositorio `lambda-architecture` en la rama `laboratorio-llm`.
3. **Ejecutar pruebas unitarias (sin Docker):**
   ```powershell
   .\venv\Scripts\python.exe -m unittest discover -s tests -v
   ```
   - **Señal de éxito:** `Ran 6 tests ... OK`.
4. **Comprobar validación de argumentos inválidos:**
   ```powershell
   .\venv\Scripts\python.exe data_sources\sensor_simulador.py --max-samples 0
   ```
   - **Señal de éxito:** mensaje `--max-samples debe ser un entero mayor a 0.` y código de salida `2`.
5. **Demo opcional con Kafka real (requiere `docker compose up -d` activo):**
   ```powershell
   .\venv\Scripts\python.exe data_sources\sensor_simulador.py --patient-id PACIENTE-200 --max-samples 10 --interval-seconds 0.05 --topic ecg_test
   ```
   - **Señal de éxito:** el proceso termina solo e imprime `intentadas=10, confirmadas=10, fallidas=0`.
6. **Límite declarado:** el paso 5 no se ejecutó en la corrida final del `2026-12-04` porque Docker/Kafka estaba detenido.

### Lista de archivos enlazados

- [Simulador modificado](../../data_sources/sensor_simulador.py)
- [Pruebas unitarias](../../tests/test_sensor_simulador.py)
- [Avance del sábado](AVANCE_SABADO.md)
- [Cambio previo conservado](../../batch/train_model.py)
- Commit de implementación y pruebas: `df5ddb91c3488904ca92daaa106e5097474590d8`

## 9. Lista de revisión antes de entregar

- [x] El reporte identifica el commit final y el entorno realmente usado.
- [x] La vista estática muestra responsabilidades y dependencias rastreables al código.
- [x] La vista física separa los nodos/entornos reales y no confunde componente con contenedor Docker.
- [x] La vista dinámica explica un escenario observable en tiempo de ejecución.
- [x] Las tres vistas describen la misma versión y usan nombres coherentes.
- [x] Cada caja y relación importante tiene evidencia o está marcada como pendiente/inferencia.
- [x] La mejora y sus exclusiones están delimitadas.
- [x] Los criterios de aceptación se relacionan con pruebas ejecutadas.
- [x] Los resultados no probados y las limitaciones se declaran claramente.
- [x] Los cambios previos del repositorio se conservaron y los cambios propios se identifican.
- [ ] Completar nombre y grupo en la Sección 1 y revisar con tus palabras la Sección 7 antes de subir.
