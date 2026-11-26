import json
import os
from confluent_kafka import Consumer, KafkaError

TOPIC = "telemetria-frio"
GROUP_ID = "grupo-alertas-frio"
BOOTSTRAP_SERVERS = "localhost:9092"
RUTA_LOG_ALERTAS = os.path.join("evidencias", "alertas_detectadas.log")


def crear_consumidor() -> Consumer:
    conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    consumidor = Consumer(conf)
    consumidor.subscribe([TOPIC])
    return consumidor


def main() -> None:
    os.makedirs(os.path.dirname(RUTA_LOG_ALERTAS), exist_ok=True)
    consumidor = crear_consumidor()

    print(f"Consumidor iniciado en el grupo '{GROUP_ID}', escuchando '{TOPIC}'...")
    print("Esperando mensajes (pulsa Ctrl+C para detener)...\n")

    try:
        with open(RUTA_LOG_ALERTAS, mode="a", encoding="utf-8") as log_file:
            while True:
                msg = consumidor.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"Error de Kafka: {msg.error()}")
                    continue

                particion = msg.partition()
                offset = msg.offset()
                vehiculo = msg.key().decode("utf-8") if msg.key() else None
                datos = json.loads(msg.value().decode("utf-8"))
                temp_c = datos.get("temp_c")

                print(
                    f"[Partición: {particion} | Offset: {offset:3d}] "
                    f"Vehículo: {vehiculo} | Temp: {temp_c:6.1f} °C"
                )

                if temp_c is not None and temp_c > -18.0:
                    linea_alerta = (
                        f"ALERTA | Partición: {particion} | Offset: {offset} | "
                        f"Vehículo: {vehiculo} | Temp: {temp_c} °C | "
                        f"Lat: {datos.get('lat')} | Lon: {datos.get('lon')} | "
                        f"Timestamp: {datos.get('timestamp_iso')}\n"
                    )
                    print(f"  >>> ¡ALERTA DE CADENA DE FRÍO! {linea_alerta.strip()}")
                    log_file.write(linea_alerta)
                    log_file.flush()

                # Confirmación manual tras procesar y persistir (semántica at-least-once)
                consumidor.commit(asynchronous=False)

    except KeyboardInterrupt:
        print("\nDetención solicitada por el usuario (Ctrl+C). Cerrando consumidor...")
    finally:
        consumidor.close()


if __name__ == "__main__":
    main()