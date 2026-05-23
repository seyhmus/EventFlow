package workers;

import com.fasterxml.jackson.databind.ObjectMapper;
import entities.DataRecord;
import entities.Flow;
import io.smallrye.mutiny.Multi;
import io.smallrye.reactive.messaging.annotations.Broadcast;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Outgoing;
import cache.FlowStore; 

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

@ApplicationScoped
public class IngressMultiplexerWorker {

    @Inject
    FlowStore flowStore; 

    private final ObjectMapper objectMapper = new ObjectMapper();
    
    private final ConcurrentHashMap<String, Pattern> patternCache = new ConcurrentHashMap<>();

    @Incoming("ingress-in")
    @Outgoing("multiplexer-out")
    @Broadcast
    public Multi<String> processAndMultiplex(String rawJson) {
        try {

            if (rawJson == null || rawJson.isBlank()) {
                System.err.println("[-] Dropping blank ingress network payload.");
                return Multi.createFrom().empty();
            }

            DataRecord inRecord = DataRecord.fromJSON(rawJson, DataRecord.class); //objectMapper.readValue(rawJson, DataRecord.class);
            if (inRecord == null || inRecord.source == null) {
                System.err.printf("[-] Received malformed tracking object with null text content: %s%n", rawJson);
                return Multi.createFrom().empty();
            }

            Collection<Flow> activeFlows = flowStore.getAll(); 

            return Multi.createFrom().iterable(activeFlows)
                .filter(flow -> flow.status == Flow.Status.ACTIVE)
                .filter(flow -> {
                    String regex = flow.sourceDataPattern != null ? flow.sourceDataPattern : ".*";
                                        
                    // Fetch from cache or compute once if not present (thread-safe)
                    Pattern pattern = patternCache.computeIfAbsent(regex, k -> 
                        Pattern.compile(regex, Pattern.CASE_INSENSITIVE)
                    );
                    
                    return pattern.matcher(inRecord.source).matches();
                })
                .map(matchedFlow -> {
                    try {
                        DataRecord multiplexedRecord = new DataRecord(); // Fresh ID generated natively
                        
                        multiplexedRecord.sourceRecordId = inRecord.sourceRecordId;
                        multiplexedRecord.sourceSystem = inRecord.sourceSystem;
                        multiplexedRecord.createdAt = inRecord.createdAt;
                        
                        multiplexedRecord.author = inRecord.author;
                        multiplexedRecord.source = inRecord.source;
                        multiplexedRecord.data = inRecord.data;
                        multiplexedRecord.language = inRecord.language;
                        
                        multiplexedRecord.flowId = matchedFlow.id; 
                        multiplexedRecord.modelName = matchedFlow.modelName;
                        multiplexedRecord.target = null; 

                        return objectMapper.writeValueAsString(multiplexedRecord);
                    } catch (Exception ex) {
                        System.err.println("[-] Error serializing multiplexed clone: " + ex.getMessage());
                        return null;
                    }
                })
                .filter(java.util.Objects::nonNull);

        } catch (Exception e) {
            System.err.println("[-] Error processing edge ingress multiplexer: " + e.getMessage());
            return Multi.createFrom().empty();
        }
    }

    /**
     * Optional utility to evict obsolete patterns if a Flow definition is altered or dropped at runtime.
     */
    public void invalidateCacheKey(String flowId, String oldRegex) {
        if (flowId != null && oldRegex != null) {
            patternCache.remove(flowId + ":" + oldRegex);
        }
    }
}