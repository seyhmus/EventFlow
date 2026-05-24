package cache;

import entities.TrainingJob;
import service.CacheService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.Map;

import org.eclipse.microprofile.config.inject.ConfigProperty;

@ApplicationScoped
public class RedisStateRepository {

    @Inject
    CacheService cacheService;

    @ConfigProperty(name = "redis.stream.key")
    String streamKey;

    private static final String PREFIX = "job:";
    private static final long TTL_HOURS = 24;

    public void save(TrainingJob job) {
        String key = PREFIX + job.id;
        cacheService.setEntity(key, job);
        // 24 Saat TTL ayarı
        cacheService.deleteWholeKey(key); // TTL zincirleme için opsiyonel, doğrudan ValueCommands üzerinden de süre
                                          // verilebilir
        cacheService.setEntity(key, job);
    }

    public TrainingJob findById(String jobId) {
        return cacheService.getEntity(PREFIX + jobId, TrainingJob.class);
    }

    public void enqueueTrainingJob(String jobId, String modelName) {
        Map<String, String> payload = Map.of("jobId", jobId, "modelName", modelName);

        cacheService.stream().xadd(streamKey, payload);
    }
}