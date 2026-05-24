package workers;

import classifier.WekaModelTrainer;
import entities.JobStatus;
import entities.TrainingJob;
import events.TrainingRequestEvent;
import io.smallrye.common.annotation.Blocking;
import cache.ModelStore;
import cache.RedisStateRepository;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.stream.Stream;

@ApplicationScoped
public class ModelTrainingWorker {

    private static final Logger LOG = LoggerFactory.getLogger(ModelTrainingWorker.class);

    @Inject
    RedisStateRepository stateRepository;

    @Inject
    ModelStore modelStore;

    @Incoming("model-training-requests-in")
    @Blocking
    public void processTrainingRequest(TrainingRequestEvent event) {
        LOG.info("Processing asynchronous training request for Job ID: {}", event.jobId());

        TrainingJob job = stateRepository.findById(event.jobId());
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
                WekaModelTrainer.TrainingOutput output = WekaModelTrainer.trainAsZip(lines, event.modelName());

                // 2. Metrics in parameter form; putModelArtifact will write x-amz-meta
                Map<String, String> finalMetadata = modelStore.saveTrainedArtifactZip(
                        event.modelName(),
                        output.zipBytes(),
                        output.metrics());

                // 3. Redis state update (for UI polling)
                job.status = JobStatus.COMPLETED;
                job.metrics = finalMetadata; // Hem manifest bilgileri hem de eğitim metrikleri burada birleşti

                stateRepository.save(job);
                LOG.info("Job ID: {} successfully finalized. All metrics synchronized to MinIO and Redis.",
                        event.jobId());
            }

        } catch (Exception e) {
            LOG.error("Failed to complete background training for job: " + event.jobId(), e);
            job.status = JobStatus.FAILED;
            job.error = e.getMessage() != null ? e.getMessage() : e.getClass().getName();
            stateRepository.save(job);
        }
    }
}