package producers;

import java.util.Properties;

public class KafkaSimpleProducer {

	public static void main(String[] args) {
		
		long startTime = System.currentTimeMillis();
		
		// TODO - Hay que añadir 3 propiedades importantes
		Properties props = new Properties();
		
		// Donde se escriben los mensajes
		// Dos serializadores
		// Opcional - Partitioner
		
		// TODO - Crear producer
		
		// TODO - Crear mensajes
		
		// TODO - Enviar mensaje
			
		long totalTime = System.currentTimeMillis() - startTime;
		System.out.println(String.format("Time elapsed in ms %d", totalTime));
	}
}
