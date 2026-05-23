package cache;

import entities.Flow;
import jakarta.enterprise.context.ApplicationScoped;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;

import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@ApplicationScoped
public class FlowStore {

    @Channel("flow-updates")
    Emitter<Flow> flowEmitter;

    public final Map<String, Flow> FLOWS = new ConcurrentHashMap<>();

    public void update(Flow flow) {
        flowEmitter.send(Message.of(flow)
                .addMetadata(OutgoingKafkaRecordMetadata.builder()
                        .withKey(flow.id)
                        .build()));
    }

    public void delete(String flowId) {
        flowEmitter.send(Message.of((Flow) null)
                .addMetadata(OutgoingKafkaRecordMetadata.builder()
                        .withKey(flowId)
                        .build()));
    }

    private volatile boolean isHydrated = false;

    // package-private: making private will make Quarkus error
    @Incoming("flow-sync")
    void sync(Flow flow, IncomingKafkaRecordMetadata<String, Flow> metadata) {
        // The key is always present in a compacted topic, even for tombstones
        String key = metadata.getKey();

        if (flow == null) {
            // This is a tombstone message (deletion)
            FLOWS.remove(key);
        } else {
            // This is an update or new record
            // Use the key from metadata to ensure consistency with the Kafka log
            FLOWS.put(key, flow);
        }

        this.isHydrated = true;
    }

    public List<Flow> getAll() {
        return new ArrayList<>(FLOWS.values());
    }

    public Flow get(String flowId) {
        return FLOWS.get(flowId);
    }

    public List<Flow> getByStatus(Flow.Status status) {
        return FLOWS.values().stream().filter(f -> f.status == status).collect(Collectors.toList());
    }

    public boolean isReady() {
        return this.isHydrated;
    }

}
