"""
=========================================================
FUENTE DE DATOS: SENSOR SIMULADOR (DATA SOURCE)
=========================================================
Este módulo representa el origen de los datos en la arquitectura Lambda.

- Actúa como un generador de flujo continuo de datos (Data Stream), 
  simulando el comportamiento de sensores de monitoreo cardíaco reales.
- El diseño es capaz de escalar a múltiples instancias (N sensores). 
  Al ejecutar varios scripts en paralelo con distintos 'patient_id', 
  se simula un entorno hospitalario de alta concurrencia.
"""

import argparse
import time
import json
import os
from datetime import datetime
import wfdb
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

# --- CONFIGURACIÓN ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
RECORD_PATH = 'data/raw/100'


def parse_args(argv=None):
    """Parsea y valida los argumentos de línea de comandos del simulador."""
    parser = argparse.ArgumentParser(
        description="Simulador de sensor ECG para la Arquitectura Lambda."
    )
    parser.add_argument(
        "--patient-id",
        default="PACIENTE-100",
        help="Identificador del paciente a simular (por defecto: PACIENTE-100).",
    )
    parser.add_argument(
        "--max-samples",
        type=int,
        default=None,
        help="Número máximo de muestras a enviar antes de detenerse (omitir para envío continuo).",
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=0.01,
        help="Intervalo en segundos entre muestras (por defecto: 0.01).",
    )
    parser.add_argument(
        "--topic",
        default=TOPIC_NAME,
        help=f"Tópico de Kafka destino (por defecto: {TOPIC_NAME}).",
    )

    args = parser.parse_args(argv)

    if not args.patient_id or not args.patient_id.strip():
        parser.error("--patient-id no puede estar vacío.")
    if args.max_samples is not None and args.max_samples <= 0:
        parser.error("--max-samples debe ser un entero mayor a 0.")
    if args.interval_seconds < 0:
        parser.error("--interval-seconds debe ser mayor o igual a 0.")
    if not args.topic or not args.topic.strip():
        parser.error("--topic no puede estar vacío.")

    args.patient_id = args.patient_id.strip()
    args.topic = args.topic.strip()
    return args


def create_producer(broker=KAFKA_BROKER):
    return KafkaProducer(
        bootstrap_servers=[broker],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )


def load_signals(record_path=RECORD_PATH):
    record = wfdb.rdrecord(record_path)
    return record.p_signal[:, 0]  # Extraer primera derivación (Canal 1)


def run_sensor(
    patient_id="PACIENTE-100",
    max_samples=None,
    interval_seconds=0.01,
    topic=TOPIC_NAME,
    producer=None,
    signals=None,
):
    if not patient_id or not str(patient_id).strip():
        raise ValueError("patient_id no puede estar vacío.")
    if max_samples is not None and max_samples <= 0:
        raise ValueError("max_samples debe ser mayor a 0.")
    if interval_seconds < 0:
        raise ValueError("interval_seconds debe ser mayor o igual a 0.")
    if not topic or not str(topic).strip():
        raise ValueError("topic no puede estar vacío.")

    print(f"[DATA SOURCE] Iniciando simulador de sensor para {patient_id} (tópico: {topic})...")

    # 1. Conexión al Bus de Mensajes (Kafka)
    if producer is None:
        try:
            producer = create_producer(KAFKA_BROKER)
            print(f"Conectado al broker en {KAFKA_BROKER}.")
        except Exception as e:
            print(f"Error conectando a Kafka: {e}")
            return None

    # 2. Lectura de la fuente de la verdad (Dataset Físico)
    if signals is None:
        try:
            print(f"Cargando dataset clínico desde: {RECORD_PATH}")
            signals = load_signals(RECORD_PATH)
        except Exception as e:
            print(f"Error leyendo archivo MIT-BIH: {e}")
            try:
                producer.close()
            except Exception:
                pass
            return None

    if len(signals) == 0:
        print("Error: el conjunto de señales está vacío.")
        try:
            producer.close()
        except Exception:
            pass
        return None

    mode_label = f"acotada ({max_samples} muestras)" if max_samples is not None else "ininterrumpida"
    print(f"Iniciando transmisión de telemetría {mode_label}...")

    # 3. Generación de Flujo
    attempted = 0
    confirmed = 0
    failed = 0
    second_count = 0

    def _on_success(_record_metadata):
        nonlocal confirmed
        confirmed += 1

    def _on_error(exc):
        nonlocal failed
        failed += 1
        print(f"[DATA SOURCE] Error confirmando envío: {exc}")

    try:
        while True:
            for value in signals:
                payload = {
                    "patient_id": patient_id,
                    "ecg_value": float(value),
                    "timestamp": datetime.now().isoformat()
                }

                attempted += 1
                try:
                    future = producer.send(topic, payload)
                    if max_samples is not None and hasattr(future, "get"):
                        future.get(timeout=10)
                        confirmed += 1
                    elif hasattr(future, "add_callback") and hasattr(future, "add_errback"):
                        future.add_callback(_on_success).add_errback(_on_error)
                    else:
                        confirmed += 1
                except Exception as e:
                    failed += 1
                    print(f"[DATA SOURCE] Fallo al enviar muestra #{attempted}: {e}")

                # Reporte cada 100 muestras (~1 segundo a frecuencia 100Hz)
                if attempted % 100 == 0:
                    second_count += 1
                    print(
                        f"[DATA SOURCE] Enviando segundo #{second_count} | "
                        f"{attempted} intentadas ({confirmed} confirmadas, {failed} fallidas)"
                    )

                if max_samples is not None and attempted >= max_samples:
                    print(f"[DATA SOURCE] Límite alcanzado ({max_samples} muestras). Finalizando...")
                    return {
                        "patient_id": patient_id,
                        "topic": topic,
                        "attempted": attempted,
                        "confirmed": confirmed,
                        "failed": failed,
                    }

                if interval_seconds > 0:
                    time.sleep(interval_seconds)

            # Al terminar el archivo, el bucle reinicia para mantener vivo el flujo continuo
            print("[DATA SOURCE] Fin del archivo. Reiniciando ciclo de transmisión...")
    except KeyboardInterrupt:
        print("\n[DATA SOURCE] Transmisión detenida manualmente.")
        return {
            "patient_id": patient_id,
            "topic": topic,
            "attempted": attempted,
            "confirmed": confirmed,
            "failed": failed,
        }
    finally:
        try:
            producer.flush()
        except Exception as e:
            print(f"[DATA SOURCE] Advertencia al vaciar buffer (flush): {e}")
        try:
            producer.close()
        except Exception as e:
            print(f"[DATA SOURCE] Advertencia al cerrar productor: {e}")
        print(
            f"[DATA SOURCE] Resumen ({patient_id} -> {topic}): "
            f"intentadas={attempted}, confirmadas={confirmed}, fallidas={failed}"
        )


if __name__ == "__main__":
    cli_args = parse_args()
    run_sensor(
        patient_id=cli_args.patient_id,
        max_samples=cli_args.max_samples,
        interval_seconds=cli_args.interval_seconds,
        topic=cli_args.topic,
    )