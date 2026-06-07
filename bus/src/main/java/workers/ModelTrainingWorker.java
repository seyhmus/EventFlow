package workers;

import classifier.WekaModelTrainer;
import entities.JobStatus;
import entities.TrainingJob;
import io.quarkus.scheduler.Scheduled;
import io.quarkus.redis.datasource.stream.StreamMessage;
import io.smallrye.common.annotation.Blocking;
import cache.ModelStore;
import cache.RedisStateRepository;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import service.CacheService;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

@ApplicationScoped
public class ModelTrainingWorker {

    private static final Logger LOG = LoggerFactory.getLogger(ModelTrainingWorker.class);

    @Inject
    RedisStateRepository stateRepository;

    @Inject
    ModelStore modelStore;

    @Inject
    CacheService cacheService;

    @ConfigProperty(name = "redis.stream.key")
    String streamKey;
    @ConfigProperty(name = "redis.group.name")
    String groupName;
    @ConfigProperty(name = "redis.consumer.name")
    String consumerName;

    @Scheduled(every = "1s", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    @Blocking
    public void pollRedisStream() {
        try {
            List<StreamMessage<String, String, String>> messages = cacheService.stream().xreadgroup(
                    groupName,
                    consumerName,
                    streamKey,
                    ">");

            if (messages != null && !messages.isEmpty()) {
                processTrainingRequest(messages.get(0));
            }
        } catch (IllegalStateException e) {
            if (e.getMessage() != null && e.getMessage().contains("closed")) {
                LOG.debug("Redis client was closed during application shutdown.");
            } else {
                LOG.error("Unexpected illegal state in Redis stream poll", e);
            }
        } catch (Exception e) {
            if (e.getMessage() != null && e.getMessage().contains("Shutdown")) {
                LOG.debug("Stream poll ignored due to framework shutdown.");
            } else {
                LOG.error("Failed to read from Redis Stream", e);
            }
        }
    }

    public void processTrainingRequest(StreamMessage<String, String, String> msg) {
        Map<String, String> payload = msg.payload();
        String jobId = payload.get("jobId");
        String modelName = payload.get("modelName");

        LOG.info("Processing asynchronous training request for Job ID: {}", jobId);

        TrainingJob job = stateRepository.findById(jobId);
        if (job == null) {
            return;
        }

        try {
            job.status = JobStatus.PROCESSING;
            stateRepository.save(job);

            byte[] fileBytes = modelStore.getTemporaryTrainingArtifact(job.id);

            try (ByteArrayInputStream bais = new ByteArrayInputStream(fileBytes);
                    BufferedReader reader = new BufferedReader(new InputStreamReader(bais, StandardCharsets.UTF_8));
                    Stream<String> lines = reader.lines()) {

                // 1. Train model and get model metrics (accuracy, precision, recall)
                WekaModelTrainer.TrainingOutput output = WekaModelTrainer.trainAsZip(lines, modelName);

                // 2. Metrics in parameter form; putModelArtifact will write x-amz-meta
                Map<String, String> finalMetadata = modelStore.saveTrainedArtifactZip(
                        modelName,
                        output.zipBytes(),
                        output.metrics());

                // 3. Redis state update (for UI polling)
                job.status = JobStatus.COMPLETED;
                job.metrics = finalMetadata; // Hem manifest bilgileri hem de eğitim metrikleri burada birleşti

                stateRepository.save(job);

                cacheService.stream().xack(streamKey, groupName, msg.id());
                LOG.info("Job ID: {} successfully finalized. All metrics synchronized to MinIO and Redis.",
                        jobId);
            }

        } catch (Exception e) {
            LOG.error("Failed to complete background training for job: " + jobId, e);
            job.status = JobStatus.FAILED;
            job.error = e.getMessage() != null ? e.getMessage() : e.getClass().getName();
            stateRepository.save(job);
        }
    }
}