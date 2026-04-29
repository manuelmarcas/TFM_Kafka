# Clasificación La Liga con Kafka Streams

Aplicación que procesa partidos de la Liga Española de Fútbol en tiempo real usando Kafka Streams,
calculando y acumulando los puntos de cada equipo jornada a jornada hasta obtener la clasificación final.

---

## Herramientas y versiones

| Herramienta | Versión        |
|-------------|----------------|
| Java        | 1.8.0_491      |
| Kafka       | 3.1.2          |
| Scala       | 2.13 (incluido en Kafka) |
| Zookeeper   | Incluido en Kafka 3.1.2  |
| Maven       | 3.x            |

Kafka está instalado en `C:\kafka`.

---

## 1. Arrancar Zookeeper

Zookeeper es necesario para que Kafka pueda gestionar el clúster. Debe arrancarse siempre primero.

```bash
C:\kafka\bin\windows\zookeeper-server-start.bat C:\kafka\config\zookeeper.properties
```

Escucha en el puerto `2181`. Dejar esta terminal abierta.

---

## 2. Arrancar Kafka

```bash
C:\kafka\bin\windows\kafka-server-start.bat C:\kafka\config\server.properties
```

Escucha en el puerto `9092`. Dejar esta terminal abierta.

---

## 3. Crear los topics

### Topic de entrada (partidos)

```bash
C:\kafka\bin\windows\kafka-topics.bat --create --topic streams-partidos-input --bootstrap-server localhost:9092
```

### Topic de salida (clasificación)

```bash
C:\kafka\bin\windows\kafka-topics.bat --create --topic streams-partidos-output --bootstrap-server localhost:9092
```

### Verificar que se han creado correctamente

```bash
C:\kafka\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

---

## 4. Flujo de la aplicación

```
DataSetPartidos.txt
        │
        │  Lee línea a línea (una por partido)
        ▼
KafkaStreamsProducer  ──────►  topic: streams-partidos-input
                                        │
                                        │  Consume y procesa cada partido
                                        ▼
                               CountLaLiga (Kafka Streams)
                               · Parsea los campos del partido
                               · Emite tokens según puntos obtenidos
                               · Acumula con count() por equipo
                                        │
                                        │  Escribe (equipo → puntos acumulados)
                                        ▼
                               topic: streams-partidos-output
                                        │
                                        │  Consume y muestra por pantalla
                                        ▼
                               KafkaStreamsConsumer
                               → Imprime la clasificación
```

---

## 5. Ejecutar la aplicación

Lanzar cada clase en una terminal separada y en este orden:

### Paso 1 — Arrancar el procesador de streams

`CountLaLiga` debe estar corriendo antes de que lleguen los mensajes.

```bash
# Desde el IDE: ejecutar CountLaLiga como clase principal
# O desde Maven:
mvn exec:java -Dexec.mainClass="kstreams.CountLaLiga"
```

### Paso 2 — Enviar los partidos

`KafkaStreamsProducer` lee el dataset y envía cada partido al topic de entrada con un retardo de 10 ms entre mensajes para simular tiempo real.

```bash
mvn exec:java -Dexec.mainClass="kstreams.KafkaStreamsProducer"
```

### Paso 3 — Consultar la clasificación

`KafkaStreamsConsumer` se puede arrancar en cualquier momento. Al tener `AUTO_OFFSET_RESET=earliest` leerá desde el principio del topic y mostrará la clasificación acumulada hasta ese instante, actualizándose en tiempo real.

```bash
mvn exec:java -Dexec.mainClass="kstreams.KafkaStreamsConsumer"
```

---

## 6. Descripción de las clases

### `CountLaLiga`

Núcleo de la aplicación. Implementa el pipeline de Kafka Streams:

1. **Lee** mensajes del topic `streams-partidos-input`.
2. **Parsea** cada línea del formato `id::temporada::jornada::local::visitante::golesLocal::golesVisitante::fecha::timestamp`.
3. **Emite tokens** según el resultado del partido:
   - Victoria local → 3 tokens con el nombre del equipo local
   - Victoria visitante → 3 tokens con el nombre del equipo visitante
   - Empate → 1 token por cada equipo
4. **Agrupa** por nombre de equipo y aplica `count()`, cuyo resultado acumulado equivale directamente a los puntos en la clasificación.
5. **Escribe** el resultado `(equipo, puntos)` en el topic `streams-partidos-output`.

El estado acumulado se almacena en un store local llamado `puntos-store`.

---

### `KafkaStreamsProducer`

Lee el fichero `../data/DataSetPartidos.txt` línea a línea y publica cada partido como un mensaje de texto en el topic `streams-partidos-input`. Introduce un retardo de 10 ms entre mensajes para simular la llegada de partidos en tiempo real.

Formato de cada mensaje enviado:
```
24522::2003-04::1::Albacete::Osasuna::0::2::30/08/2003::1062194400.0
```

---

### `KafkaStreamsConsumer`

Consume el topic `streams-partidos-output` e imprime por pantalla cada actualización de la clasificación con el formato:

```
partition =  0   offset =    5   key =             Osasuna value =   9  timestamp = 1234567890
```

Utiliza `LongDeserializer` para el valor ya que los puntos se publican como `Long`. Arranca siempre desde el principio del topic (`earliest`) para ver la clasificación completa, no solo las actualizaciones nuevas.

---

## Notas

- Los mensajes de `SLF4J` que aparecen al arrancar son avisos informativos, no errores. La aplicación funciona con normalidad.
- Si se relanza la aplicación y el `APPLICATION_ID` (`streams-laliga`) ya tiene estado previo en Kafka, los contadores continuarán desde donde se dejaron. Para empezar desde cero hay que eliminar y recrear los topics, o cambiar el `APPLICATION_ID`.
