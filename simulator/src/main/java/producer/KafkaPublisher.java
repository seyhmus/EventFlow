package producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import entities.DataRecord;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class KafkaPublisher implements AutoCloseable {

    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final ObjectMapper objectMapper;

    public KafkaPublisher(String bootstrapServers, String topic) {
        this.topic = topic;
        this.objectMapper = new ObjectMapper();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Reliability settings for high-throughput pipeline testing
        props.put(ProducerConfig.ACKS_CONFIG, "1"); 
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10); // Batch slightly for network efficiency

        this.producer = new KafkaProducer<>(props);
    }

    public void publish(DataRecord record) throws Exception {
        String jsonPayload = objectMapper.writeValueAsString(record);
        
        // Partition by record ID to ensure uniform distribution across Kafka partitions
        ProducerRecord<String, String> kafkaRecord = new ProducerRecord<>(
                this.topic, 
                record.id, 
                jsonPayload
        );

        this.producer.send(kafkaRecord, (metadata, exception) -> {
            if (exception != null) {
                System.err.println("[-] Failed to stream record to ingress topology: " + exception.getMessage());
            }
        });
    }

    @Override
    public void close() {
        if (this.producer != null) {
            this.producer.flush();
            this.producer.close();
        }
    }
}