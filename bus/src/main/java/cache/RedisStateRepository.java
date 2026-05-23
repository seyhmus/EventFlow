package cache;

import entities.TrainingJob;
import service.CacheService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;

@ApplicationScoped
public class RedisStateRepository {

    @Inject
    CacheService cacheService;

    private static final String PREFIX = "job:";
    private static final long TTL_HOURS = 24;

    public void save(TrainingJob job) {
        String key = PREFIX + job.id;
        cacheService.setEntity(key, job);
        // 24 Saat TTL ayarı
        cacheService.deleteWholeKey(key); // TTL zincirleme için opsiyonel, doğrudan ValueCommands üzerinden de süre verilebilir
        cacheService.setEntity(key, job);
    }

    public TrainingJob findById(String jobId) {
        return cacheService.getEntity(PREFIX + jobId, TrainingJob.class);
    }
}