package serdes;

import io.quarkus.kafka.client.serialization.ObjectMapperDeserializer;
import entities.Flow;

public class FlowDeserializer extends ObjectMapperDeserializer<Flow> {
    public FlowDeserializer() {
        super(Flow.class);
    }
}