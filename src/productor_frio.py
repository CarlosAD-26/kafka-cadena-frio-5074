import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

TOPIC = "telemetria-frio"
BOOTSTRAP_SERVERS = ["localhost:9092"]
VEHICULOS = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]
TOTAL_EVENTOS = 60

# Coordenadas base en torno a Sevilla para simular desplazamiento realista
COORDENADAS_BASE = {
    "CAM-01": (37.3891, -5.9845),
    "CAM-02": (37.3754, -5.9903),
    "CAM-03": (37.4021, -5.9682),
    "CAM-04": (37.3618, -5.9750),
}


def crear_productor() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def main() -> None:
    productor = crear_productor()
    
    num_anomalias_objetivo = random.randint(6, 10)
    indices_anomalias = set(random.sample(range(TOTAL_EVENTOS), num_anomalias_objetivo))

    anomalias_emitidas = 0

    print(f"Iniciando emisión de {TOTAL_EVENTOS} eventos al topic '{TOPIC}'...\n")

    try:
        for i in range(TOTAL_EVENTOS):
            vehiculo = VEHICULOS[i % len(VEHICULOS)]
            es_anomalia = i in indices_anomalias

            if es_anomalia:
                temp_c = round(random.uniform(-17.5, -14.0), 1)
                anomalias_emitidas += 1
            else:
                temp_c = round(random.uniform(-22.0, -18.5), 1)

            lat_base, lon_base = COORDENADAS_BASE[vehiculo]
            lat = round(lat_base + random.uniform(-0.015, 0.015), 4)
            lon = round(lon_base + random.uniform(-0.015, 0.015), 4)

            timestamp_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

            evento = {
                "vehiculo": vehiculo,
                "temp_c": temp_c,
                "lat": lat,
                "lon": lon,
                "timestamp_iso": timestamp_iso,
            }

            futuro = productor.send(TOPIC, key=vehiculo, value=evento)
            metadatos = futuro.get(timeout=10)

            marca_alerta = " [ANOMALÍA > -18.0°C]" if temp_c > -18.0 else ""
            print(
                f"[{i + 1:02d}/{TOTAL_EVENTOS}] Vehículo: {vehiculo} | "
                f"Temp: {temp_c:6.1f} °C | "
                f"Partición: {metadatos.partition} | "
                f"Offset: {metadatos.offset}{marca_alerta}"
            )

            time.sleep(0.5)

    finally:
        productor.flush()
        productor.close()

    print("\n--- RESUMEN DE EMISIÓN ---")
    print(f"Total de eventos enviados: {TOTAL_EVENTOS}")
    print(f"Total de anomalías emitidas (temp_c > -18.0 °C): {anomalias_emitidas}")


if __name__ == "__main__":
    main()