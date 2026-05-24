package cache;

import model.ModelManifest;
import model.ModelType;
import io.minio.*;
import io.minio.messages.Item;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.*;

@ApplicationScoped
public class ModelStore {

    @Inject
    MinioClient minioClient;

    private static final String BUCKET = "dsm.models";
    private static final String TMP_BUCKET = "dsm.tmp";

    public List<Map<String, String>> listModelsWithMetadata() throws Exception {
        Iterable<Result<Item>> results = minioClient.listObjects(
                ListObjectsArgs.builder().bucket(BUCKET).build());

        List<Map<String, String>> modelInfos = new ArrayList<>();
        for (Result<Item> result : results) {
            String name = result.get().objectName();
            StatObjectResponse stat = minioClient.statObject(
                    StatObjectArgs.builder().bucket(BUCKET).object(name).build());

            Map<String, String> info = new HashMap<>();
            info.put("name", name);
            info.put("trainedat", stat.lastModified().toString());

            stat.userMetadata().forEach((k, v) -> {
                String cleanKey = k.toLowerCase().replace("x-amz-meta-", "");
                info.put(cleanKey, v);
            });

            modelInfos.add(info);
        }
        return modelInfos;
    }

    /**
     * Routes a live incoming input stream directly to the scratchpad bucket.
     */
    public void putTemporaryTrainingArtifact(String objectKey, InputStream inputStream) throws Exception {
        minioClient.putObject(
                PutObjectArgs.builder()
                        .bucket(TMP_BUCKET)
                        .object(objectKey)
                        // -1 indicates unknown length; 10485760 (10MB) is the chunk size for multipart
                        // streaming
                        .stream(inputStream, -1, 10485760)
                        .contentType("text/plain")
                        .build());
    }

    public byte[] getTemporaryTrainingArtifact(String objectKey) throws Exception {
        try (GetObjectResponse response = minioClient.getObject(
                GetObjectArgs.builder()
                        .bucket(TMP_BUCKET)
                        .object(objectKey)
                        .build())) {

            return response.readAllBytes();
        }
    }

    public void putModelArtifact(String name, byte[] modelBytes, ModelManifest manifest) throws Exception {
        Map<String, String> userMeta = new HashMap<>();

        // Temel manifest bilgilerini S3 User Metadata olarak eşliyoruz
        userMeta.put("model-type", manifest.type().name());
        userMeta.put("version", manifest.version());
        userMeta.put("language", manifest.language());
        userMeta.put("tokenizer-type", manifest.tokenizerType());
        userMeta.put("status", "STAGING"); // Yeni gelen her model varsayılan olarak STAGING başlar

        // ZipParser pass this after reading config.json, only applicable to ONNX
        if (manifest.id2label() != null && !manifest.id2label().isEmpty()) {
            // Sizin projenizdeki mevcut StringLabels encoder yapısı
            StringLabels encoder = new StringLabels();
            userMeta.put("labels", encoder.encode(manifest.id2label()));
        }

        // Any additional metrics coming from training
        if (manifest.properties() != null) {
            manifest.properties().forEach((k, v) -> userMeta.put("prop-" + k.toLowerCase(), v));
        }

        // Bellekteki (RAM) byte akışını doğrudan MinIO'ya stream ediyoruz
        try (ByteArrayInputStream bais = new ByteArrayInputStream(modelBytes)) {
            minioClient.putObject(
                    PutObjectArgs.builder()
                            .bucket(BUCKET)
                            .object(name)
                            .userMetadata(userMeta)
                            .stream(bais, modelBytes.length, -1)
                            .contentType("application/octet-stream")
                            .build());
        }
    }

    private static class StringLabels {
        public String encode(Map<String, String> map) {
            StringJoiner sj = new StringJoiner(",");
            map.keySet().stream().sorted().forEach(k -> sj.add(k + ":" + map.get(k)));
            return sj.toString();
        }
    }

    public void updateObjectMetadata(String modelName, Map<String, String> updatedFields) throws Exception {

        // Read object meta from S3/MinIO
        StatObjectResponse stat = minioClient.statObject(
                StatObjectArgs.builder().bucket(BUCKET).object(modelName).build());

        Map<String, String> newMeta = new HashMap<>();

        // Create a map from stat after cleaning
        stat.userMetadata().forEach((k, v) -> {
            String cleanKey = k.toLowerCase().replace("x-amz-meta-", "");
            newMeta.put(cleanKey, v);
        });

        // info added by the user in UI
        newMeta.putAll(updatedFields);

        // Replace the meta
        minioClient.copyObject(
                CopyObjectArgs.builder()
                        .bucket(BUCKET)
                        .object(modelName)
                        .source(CopySource.builder().bucket(BUCKET).object(modelName).build())
                        .userMetadata(newMeta)
                        .metadataDirective(Directive.REPLACE) // Mevcut etiketleri yenileriyle ez
                        .build());
    }

    public void deploy(String modelName) throws Exception {
        Map<String, String> deployFields = new HashMap<>();
        deployFields.put("status", "ACTIVE");

        this.updateObjectMetadata(modelName, deployFields);
    }

    public Map<String, String> saveTrainedArtifactZip(String modelName, byte[] zipBytes,
            Map<String, String> trainingMetrics) throws Exception {
        // When training is done, it creates a temporary manifest DTO (default tr and
        // WEKA for now)
        ModelManifest manifest = new ModelManifest(
                ModelType.WEKA,
                "1.0.0",
                "tr",
                "none",
                new HashMap<>(),
                trainingMetrics);

        putModelArtifact(modelName, zipBytes, manifest);

        // Update cache
        Map<String, String> executionMeta = new HashMap<>();
        executionMeta.put("type", "WEKA");
        executionMeta.put("language", "tr");
        executionMeta.put("status", "STAGING");
        executionMeta.putAll(trainingMetrics);
        return executionMeta;
    }

    public void purge(String name) throws Exception {
        minioClient.removeObject(RemoveObjectArgs.builder().bucket(BUCKET).object(name).build());
    }

}
