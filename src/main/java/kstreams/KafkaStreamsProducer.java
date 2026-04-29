package kstreams;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.stream.Stream;

public class KafkaStreamsProducer {

    private static final String KAFKA_HOST = "localhost:9092";
    private static final String TOPIC = "streams-partidos-input";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_HOST);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        Producer<String, String> producer = new KafkaProducer<>(props);

        String fileName = "data/DataSetPartidos.txt";

        Stream<String> stream = null;

        try {
            stream = Files.lines(Paths.get(fileName));
            stream.forEach(line -> {
                System.out.println("Sending message: " + line);
                producer.send(new ProducerRecord<>(TOPIC, line));
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        } catch (IOException e) {
            e.printStackTrace();
        } finally {
            if (stream != null)
                stream.close();
        }

        producer.flush();
        producer.close();
    }
}
