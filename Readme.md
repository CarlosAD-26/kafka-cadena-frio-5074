# Migración de Ingestión Batch a Event Streaming con Apache Kafka 4.0 (KRaft)

**Caso de Uso:** FríoSur Logística S. L. — Monitorización en tiempo real de la cadena de frío ($> -18.0\,^\circ\text{C}$)

---

## 1. Contexto y Arquitectura del Proyecto

**FríoSur Logística S. L.** operaba una arquitectura heredada en la que cada camión de su flota frigorífica enviaba cada minuto pequeños ficheros CSV con telemetría térmica y GPS directamente a **Apache Hadoop (HDFS)**. Este diseño provocaba dos cuellos de botella críticos en producción:
1. **Degradación del NameNode de HDFS (*Small Files Problem*):** saturación de memoria y metadatos al acumular miles de ficheros diminutos diariamente.
2. **Latencia crítica en alertas:** los procesos *batch* tardaban horas en detectar roturas de la cadena de frío (temperatura superior a $-18.0\,^\circ\text{C}$), comprometiendo cargas farmacéuticas y alimentarias.

Para resolverlo, este repositorio implementa un prototipo basado en **Apache Kafka 4.0.0 en modo KRaft** (sin ZooKeeper) sobre Docker que desacopla la ingestión en tiempo real, garantiza el orden cronológico por matrícula (`key=vehiculo`), escala horizontalmente el consumo mediante *Consumer Groups* con confirmación manual de *offsets* (*at-least-once*) y deja preparada la arquitectura para su futura consolidación en **Apache Spark Structured Streaming** hacia HDFS.

### Estructura del Repositorio

```text
kafka-cadena-frio-5074/
├── docker-compose.yml               # Despliegue de Apache Kafka 4.0.0 en modo combinado KRaft
├── requirements.txt                 # Dependencias cliente Python (confluent-kafka / kafka-python-ng)
├── README.md                        # Documentación de despliegue, pruebas y análisis arquitectónico
├── src/
│   ├── productor_frio.py            # Simulador de flota (4 camiones, 60 eventos, acks="all")
│   └── consumidor_alertas.py        # Consumidor fiable at-least-once con persistencia de alertas
└── evidencias/
    ├── E1_topic_describe.txt        # Metadatos del topic telemetria-frio (3 particiones)
    ├── E2_productor_salida.txt      # Salida de ejecución del productor y conteo de anomalías
    ├── E3A_group_antes_fallo.txt    # Reparto inicial de particiones entre 2 consumidores
    ├── E3B_group_despues_fallo.txt  # Reequilibrio tras caída de un nodo y LAG = 0
    └── alertas_detectadas.log       # Registro persistente de anomalías térmicas (> -18.0 °C)
```

---

## 2. Guía de Despliegue y Reproducción

### Prerrequisitos
* **Docker Engine / Docker Desktop** con Docker Compose v2 operativo.
* **Python 3.10+** con entorno virtual (`venv`) y la librería cliente instalada:
  ```bash
  pip install -r requirements.txt
  ```

### Paso 1: Levantar Apache Kafka 4.0 (KRaft) y crear el Topic
1. Arrancar el contenedor desde la raíz del proyecto:
   ```bash
   docker compose up -d
   docker logs kafka-kraft-5074
   ```
2. Crear el *Topic* `telemetria-frio` con **3 particiones** y **factor de replicación 1**, e inspeccionar sus metadatos (**Evidencia E1**):
   ```bash
   docker exec -it kafka-kraft-5074 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic telemetria-frio --partitions 3 --replication-factor 1
   docker exec -it kafka-kraft-5074 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic telemetria-frio
   ```

### Paso 2: Protocolo de Consumo Fiable y Reequilibrio en Caliente
1. **Iniciar dos instancias consumidoras** en dos terminales independientes dentro del grupo `grupo-alertas-frio`:
   ```bash
   python src/consumidor_alertas.py
   ```
2. **Verificar el reparto inicial de particiones (Evidencia E3-A):** comprobar en una tercera terminal que las 3 particiones se reparten (`2` y `1`) entre los dos `CONSUMER-ID`:
   ```bash
   docker exec -it kafka-kraft-5074 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group grupo-alertas-frio
   ```
3. **Ejecutar el productor de telemetría (Evidencia E2):**
   ```bash
   python src/productor_frio.py
   ```
4. **Simular caída y reequilibrio (Evidencias E3-B y E4):** detener bruscamente uno de los consumidores con `Ctrl+C` hacia la mitad de la emisión (eventos 25–30). Al finalizar el productor, volver a ejecutar `--describe --group grupo-alertas-frio` para confirmar que el consumidor superviviente asume las **3 particiones** con `CURRENT-OFFSET = LOG-END-OFFSET` y **`LAG = 0`**, y verificar que el total de líneas en `evidencias/alertas_detectadas.log` coincide exactamente con las anomalías emitidas.

---

## 3. Análisis Arquitectónico

### 3.1. HDFS frente a Kafka: Resolución del *Small Files Problem*
En HDFS, el **NameNode** mantiene íntegramente en memoria RAM el espacio de nombres del sistema de ficheros y el mapa de bloques (aproximadamente 150 bytes por objeto). Cuando los camiones de FríoSur Logística volcaban miles de CSV diminutos cada minuto directamente en HDFS, el *NameNode* sufría agotamiento de memoria y saturación de llamadas RPC, además de penalizar el rendimiento de lectura por la apertura masiva de ficheros pequeños.

Apache Kafka resuelve esta limitación actuando como **capa de desacoplamiento y búfer distribuido basado en registros inmutables de escritura secuencial (*commit log*)**:
* **Escritura secuencial y *zero-copy*:** en lugar de crear un fichero por cada lectura de sensor, Kafka anexa los eventos secuencialmente al final de los ficheros de segmento de cada partición, apoyándose en la *OS Page Cache* del sistema operativo y transferencias *zero-copy* (`sendfile`) para ingestar flujos masivos con latencia de milisegundos.
* **Separación de rutas caliente y fría:** permite que los consumidores de alertas procesen eventos en tiempo real según llegan, mientras que el almacenamiento histórico en HDFS se delega a un consumidor *micro-batch* (como Apache Spark Structured Streaming) que agrupa miles de mensajes en ficheros columnares grandes y optimizados (formato Parquet), evitando generar archivos pequeños en el *Data Lake*.

### 3.2. Claves de particionado, orden cronológico y escalado de consumidores
* **Consecuencia de eliminar el parámetro `key`:** Apache Kafka solo garantiza el orden estricto de los mensajes **dentro de una misma partición**, nunca de forma global entre particiones distintas. Si se elimina `key=vehiculo` en `productor.send(...)`, el productor reparte los eventos mediante un esquema cíclico (*round-robin*) o por lotes (*sticky partitioner*) entre las 3 particiones. Como resultado, las lecturas consecutivas de un mismo camión (`CAM-01`) quedarían repartidas en particiones diferentes y podrían consumirse fuera de secuencia temporal por procesos concurrentes, invalidando la trazabilidad térmica de cada vehículo.
* **Papel de una 4.ª instancia en `grupo-alertas-frio` con 3 particiones:** En Kafka, la partición es la unidad máxima de paralelismo dentro de un *Consumer Group*, ya que cada partición únicamente puede ser asignada a un único consumidor del grupo al mismo tiempo. Al contar `telemetria-frio` con **3 particiones**, tres instancias procesarán una partición cada una y la **4.ª instancia permanecerá inactiva (*idle*)** sin recibir mensajes, actuando exclusivamente como nodo de respaldo en espera (*hot standby*) listo para asumir una partición en caso de caída de alguno de los tres consumidores activos.

### 3.3. Puente hacia Apache Spark Structured Streaming (Dual Listeners)
Al desplegar un contenedor de Apache Spark dentro de la misma red interna de Docker para leer `telemetria-frio` y volcarlo en Parquet sobre HDFS, la dirección `localhost:9092` dentro del contenedor de Spark apuntaría al propio contenedor y no al broker de Kafka. Para que coexistan simultáneamente el acceso externo desde la máquina anfitriona (`localhost:9092`) y el acceso interno entre contenedores Docker (`kafka:9092`), es necesario configurar **dos *listeners* diferenciados** en el `docker-compose.yml`:

```yaml
KAFKA_LISTENERS: INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://localhost:9092
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
```

Con esta configuración, los scripts locales en Python continúan conectándose mediante `localhost:9092` (`EXTERNAL`), mientras que los *jobs* de Spark Structured Streaming dentro de la red Docker emplean `kafka:29092` (`INTERNAL`) para consumir el flujo y persistirlo en la capa Bronce de HDFS sin fragmentación de ficheros. *(Nota: si se desea conservar exactamente el puerto `9092` para la red interna `kafka:9092`, basta con invertir los puertos mapeados en el anfitrión, exponiendo por ejemplo `"9094:9092"` y anunciando `INTERNAL://kafka:9092,EXTERNAL://localhost:9094`).*

---

## 4. Referencias


[1] Apache Software Foundation, «Apache Kafka 4.0 Documentation», *Apache Kafka*. [En línea]. Disponible en: https://kafka.apache.org/documentation/

[2] Apache Software Foundation, «HDFS Architecture Guide», *Apache Hadoop Documentation*. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
