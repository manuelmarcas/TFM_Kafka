package kstreams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class CountLaLiga {

    private static final String TOPIC_INPUT  = "streams-partidos-input";
    private static final String TOPIC_OUTPUT = "streams-partidos-output";

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "streams-laliga");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        final StreamsBuilder builder = new StreamsBuilder();

        // 1) Leer partidos del topic de entrada
        KStream<String, String> source1 = builder.stream(
                TOPIC_INPUT,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // 2) Cada partido genera N tokens con el nombre del equipo:
        //    victoria  -> 3 tokens del equipo ganador
        //    empate    -> 1 token por equipo
        //    Luego se convierte a (equipo -> equipo) para agrupar por nombre.
        //
        //    Formato esperado del dataset (separado por "::"):
        //    campo[3]=local, campo[4]=visitante, campo[5]=golesLocal, campo[6]=golesVisitante
        KStream<String, String> source2 = source1
                .flatMapValues(value -> {
                    List<String> tokens = new ArrayList<>();
                    try {
                        String[] data = value.split("::");
                        String local      = data[3].trim();
                        String visitante  = data[4].trim();
                        int golesLocal    = Integer.parseInt(data[5].trim());
                        int golesVisita   = Integer.parseInt(data[6].trim());

                        if (golesLocal > golesVisita) {
                            tokens.add(local); tokens.add(local); tokens.add(local);
                        } else if (golesLocal < golesVisita) {
                            tokens.add(visitante); tokens.add(visitante); tokens.add(visitante);
                        } else {
                            tokens.add(local);
                            tokens.add(visitante);
                        }
                    } catch (Exception e) {
                        System.err.println("Linea ignorada: " + value + " -> " + e.getMessage());
                    }
                    return tokens;
                })
                .map((key, value) -> KeyValue.pair(value, value));

        // 3) Agrupar por equipo y contar -> el conteo equivale a los puntos acumulados
        KGroupedStream<String, String> source3 = source2.groupBy((key, value) -> value);

        KTable<String, Long> source4 = source3.count(
                Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("puntos-store")
        );

        // 4) Publicar clasificacion en el topic de salida
        source4.toStream().to(TOPIC_OUTPUT, Produced.with(Serdes.String(), Serdes.Long()));

        final Topology topology = builder.build();
        final KafkaStreams streams = new KafkaStreams(topology, props);
        final CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread("streams-shutdown-hook") {
            @Override
            public void run() {
                streams.close();
                latch.countDown();
            }
        });

        try {
            streams.start();
            latch.await();
        } catch (Exception e) {
            System.exit(1);
        }
        System.exit(0);
    }
}
