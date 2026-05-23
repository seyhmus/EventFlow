package serdes;

import events.TrainingRequestEvent;
import io.quarkus.kafka.client.serialization.ObjectMapperDeserializer;

public class TrainingRequestEventDeserializer extends ObjectMapperDeserializer<TrainingRequestEvent> {
    // Kafka'nın aradığı o meşhur parametresiz public constructor!
    public TrainingRequestEventDeserializer() {
        // Üst sınıfa hangi veri tipini çözümleyeceğini açıkça paslıyoruz
        super(TrainingRequestEvent.class);
    }
}