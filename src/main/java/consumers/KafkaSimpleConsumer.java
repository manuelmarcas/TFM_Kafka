package consumers;

import java.util.Properties;

public class KafkaSimpleConsumer {

	public static void main(String[] args) {

		long startTime = System.currentTimeMillis();

		// TODO - Hay que añadir 6 propiedades importantes
		Properties props = new Properties();
		
		// De donde se leen los datos
		// Quien lee los datos
		// Dos deserializadores
		// Opcional - Como marcar como leidos los mensajes		
		// Opcional - Desde donde empezar a leer
		
		// TODO - Crear consumer
		
		// TODO - Leer mensajes
		
		// TODO - Procesamiento de los mensajes
		
		// TODO - Parar de leer mensajes
		
		long totalTime = System.currentTimeMillis() - startTime;
		System.out.println(String.format("Time elapsed %d ms", totalTime));
	}
}
