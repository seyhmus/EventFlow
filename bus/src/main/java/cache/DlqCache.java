package cache;

import entities.DataRecord;
import entities.FailedRecord;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import service.CacheService;

import org.eclipse.microprofile.reactive.messaging.Incoming;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@ApplicationScoped
public class DlqCache {

    @Inject
    CacheService cacheService;

    private static final String PREFIX = "dlq:error:";

    // In-memory index tracking active tracking IDs across hot-reloads
    private final Set<String> activeIds = ConcurrentHashMap.newKeySet();

    // 1. Background listener tracking Flink cluster topics
    @Incoming("dlq-in")
    public void consumeFailedRecordsFromFlink(FailedRecord failedRecord) {
        if (failedRecord != null && failedRecord.id != null) {
            String key = PREFIX + failedRecord.id;
            cacheService.setEntity(key, failedRecord);
            activeIds.add(failedRecord.id);
        }
    }

    // 2. Background listener tracking local Quarkus app loop exceptions
    @Incoming("classify-in-dlq-in")
    public void consumeFailedRecordsFromQuarkus(DataRecord rawRecord) {
        if (rawRecord != null && rawRecord.id != null) {
            String stepContext = "[STEP: QUARKUS_ROUTING_TIER]";
            String errorMessage = stepContext + " Flow configuration missing or local state cache unhydrated.";
            FailedRecord failedRecord = new FailedRecord(rawRecord, errorMessage, "QUARKUS_ROUTING");

            String key = PREFIX + failedRecord.id;
            cacheService.setEntity(key, failedRecord);
            activeIds.add(failedRecord.id);
        }
    }

    public List<FailedRecord> getAllFailures() {
        List<FailedRecord> list = new ArrayList<>();
        List<String> brokenIds = new ArrayList<>();

        for (String id : activeIds) {
            FailedRecord record = cacheService.getEntity(PREFIX + id, FailedRecord.class);
            if (record != null) {
                list.add(record);
            } else {
                // If another cluster node or a batch action deleted it from Redis, flag it for
                // index cleanup
                brokenIds.add(id);
            }
        }

        // Keep the local memory index synchronized with Redis state mutations
        activeIds.removeAll(brokenIds);
        return list;
    }

    public FailedRecord get(String id) {
        if (id == null)
            return null;
        return cacheService.getEntity(PREFIX + id, FailedRecord.class);
    }

    public void remove(String id) {
        if (id == null)
            return;
        // Match the signature pattern visible inside RedisStateRepository
        cacheService.deleteWholeKey(PREFIX + id);
        activeIds.remove(id);
    }
}