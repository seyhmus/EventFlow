package inci;

import entities.DataRecord;
import entities.FailedRecord;
import model.ModelManifest;
import model.ModelType;
import classifier.TextClassifier;
import classifier.TextClassifierFactory;
import classifier.DefaultTextClassifierFactory;
import classifier.Id2LabelParser;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.formats.json.JsonSerializationSchema;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DataStreamJob {

    // Infrastructure configuration fallback strings
    static final String KAFKA_BROKERS = System.getenv().getOrDefault("KAFKA_BROKERS", "localhost:9092");
    static final String MINIO_BASE_URL = System.getenv().getOrDefault("MINIO_URL", "http://localhost:9200/dsm.models/");
    static final String SOURCE_TOPIC = "dsm.data.raw";
    static final String SINK_TOPIC = "dsm.classified";
    static final String DLQ_CLASSIFY_SINK = "dsm.classification.failed";
    static final String STAGE_PASS_PREFIX = "PASSED_";

    private static final Logger LOG = LoggerFactory.getLogger(DataStreamJob.class);
    private static TextClassifierFactory CLASSIFIER_FACTORY;

    // Eagerly instantiate the thread-safe global reflection factory for ML
    // instances
    static {
        try {
            CLASSIFIER_FACTORY = new DefaultTextClassifierFactory();
        } catch (Exception e) {
            LOG.error("Failed to initialize global factory", e);
        }
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // High-throughput, non-blocking Kafka consumer connection definition
        KafkaSource<DataRecord> source = KafkaSource.<DataRecord>builder()
                .setBootstrapServers(KAFKA_BROKERS)
                .setTopics(SOURCE_TOPIC)
                .setGroupId("flink-flink-group")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(DataRecord.class))
                .build();

        // Output sink target for successfully tagged domain entities
        KafkaSink<DataRecord> successSink = KafkaSink.<DataRecord>builder()
                .setBootstrapServers(KAFKA_BROKERS)
                .setRecordSerializer(KafkaRecordSerializationSchema.<DataRecord>builder()
                        .setTopic(SINK_TOPIC)
                        .setValueSerializationSchema(
                                new SerializationSchema<DataRecord>() {
                                    @Override
                                    public byte[] serialize(DataRecord record) {

                                        try {
                                            // Attempt serialization matching internal View settings
                                            String pristineJson = record
                                                    .toJSON(util.SerializationViews.PublicStorage.class);
                                            return pristineJson.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                                        } catch (Exception e) {
                                            // Fallback configuration path on parsing faults
                                            return record.toJSON().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                                        }
                                    }
                                })
                        .build())
                .build();

        // Dead Letter Queue (DLQ) diagnostic monitoring boundary sink
        KafkaSink<FailedRecord> dlqSink = KafkaSink.<FailedRecord>builder()
                .setBootstrapServers(KAFKA_BROKERS)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(DLQ_CLASSIFY_SINK)
                                .setValueSerializationSchema(new JsonSerializationSchema<FailedRecord>())
                                .build())
                .build();

        // Bind incoming streams, enforce flow grouping, and handoff to adaptive
        // micro-batch routing state
        SingleOutputStreamOperator<DataRecord> processedStream = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source")
                .keyBy(record -> record.flowId)
                .process(new BatchedClassify());

        processedStream.sinkTo(successSink);
        processedStream.getSideOutput(BatchedClassify.DLQ_TAG).sinkTo(dlqSink);

        env.execute("DSM Record Topology");
    }

    /**
     * Statefully routes incoming items based on ModelType metadata headers.
     * Keeps latency at absolute zero for basic JVM classifiers (Weka/SVM) while
     * enforcing structured 2D vectorized execution buffering for deep neural
     * networks (ONNX).
     */
    public static class BatchedClassify extends KeyedProcessFunction<String, DataRecord, DataRecord> {
        public static final String STAGE_NAME = "CLASSIFY";
        /**
         * State tracking flag prefixed to the system metadata properties of a
         * {@link DataRecord}. This acts as an idempotent marker; if a record fails
         * downstream or is re-queued and flows back through this operator,
         * checking this property prevents the pipeline from executing redundant steps.
         */
        public static final String STAGE_PASS_INDICATOR = STAGE_PASS_PREFIX + STAGE_NAME;

        // Boundaries for micro-batch operations
        public static final int BATCH_SIZE_THRESHOLD = 16;
        public static final long MAX_TIMEOUT_MS = 50;

        public static final OutputTag<FailedRecord> DLQ_TAG = new OutputTag<>("dsm.classification.failed",
                TypeInformation.of(FailedRecord.class));

        // Keyed States, Apache Flink automatically shards and isolates their data per
        // unique flowId

        // Caches the hot ML engine instance per flow
        private transient ValueState<TextClassifier> classifierState;

        // Flow' assigned model Type (ONNX vs WEKA). Flink engine instantly bypasses
        // micro-batching for SVM
        private transient ValueState<ModelType> modelTypeState;

        // Physical queue for ONNX flows. Holds in-flight records until size hits the
        // limit (or barrier expires)
        private transient ListState<DataRecord> bufferState;

        /**
         * Stores the precise processing-time epoch timestamp (in milliseconds) at which
         * the active micro-batch window is scheduled to expire and force-flush.
         * This value acts as an absolute state reference so that when a batch fills up
         * early due to a throughput spike, we can look up and delete the registered
         * timer cleanly, preventing stale, phantom callbacks from waking up empty
         * threads.
         */
        private transient ValueState<Long> timerState;

        // INITIALIZATION PHASE (Binds descriptor schemas to the state backend)
        @Override
        public void open(OpenContext ctx) throws Exception {
            // ctx is used for task-level setup.
            // getRuntimeContext() handles state backend registrations.
            this.classifierState = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "localClassifierState", TypeInformation.of(TextClassifier.class)));

            this.modelTypeState = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "modelTypeState", TypeInformation.of(ModelType.class)));

            this.bufferState = getRuntimeContext().getListState(new ListStateDescriptor<>(
                    "bufferState", TypeInformation.of(DataRecord.class)));

            this.timerState = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "timerState", Types.LONG));
        }

        @Override
        public void processElement(DataRecord record, Context ctx, Collector<DataRecord> out) throws Exception {
            // Short-circuit parsing tracking if item configuration flags it as
            // pre-processed
            if (record.properties != null && "TRUE".equalsIgnoreCase(record.getSystemMetadata(STAGE_PASS_INDICATOR))) {
                out.collect(record);
                return;
            }

            // Lazy initialization hook on task cache miss
            TextClassifier classifier = classifierState.value();
            ModelType mType = modelTypeState.value();

            if (classifier == null || mType == null) {
                ModelLoadingResult result = loadClassifierAndType(record.modelName);
                classifier = result.classifier;
                mType = result.modelType;

                classifierState.update(classifier);
                modelTypeState.update(mType);
            }

            // CRITICAL STRATEGIC ROUTING SPLIT
            if (mType == ModelType.WEKA) {
                // BYPASS BATCHING OVERHEAD FOR SVM: Process inline immediately to prevent
                // artificial latency
                try {
                    record.target = classifier.classify(record.data);
                    record.setSystemMetadata(STAGE_PASS_INDICATOR, "TRUE");
                    out.collect(record);
                } catch (Exception e) {
                    LOG.error("Weka execution block failed for single record.", e);
                    ctx.output(DLQ_TAG, new FailedRecord(record, e.getMessage(), STAGE_NAME));
                }
            } else {
                // ENFORCE DEEP LEARNING STRATEGY: Append element to key-partitioned list state
                bufferState.add(record);
                List<DataRecord> currentBuffer = new ArrayList<>();
                bufferState.get().forEach(currentBuffer::add);

                // Register tracking timer ONLY if this is the initial element inside the fresh
                // buffer matrix
                if (currentBuffer.size() == 1) {
                    long triggerTime = ctx.timerService().currentProcessingTime() + MAX_TIMEOUT_MS;
                    ctx.timerService().registerProcessingTimeTimer(triggerTime);
                    timerState.update(triggerTime);
                }

                // Push tensor matrices out to hardware execution layers instantly when max
                // batch width hits 16
                if (currentBuffer.size() >= BATCH_SIZE_THRESHOLD) {
                    flushBatch(currentBuffer, classifier, ctx, out);

                    // Clear tracking metrics state safely
                    Long registeredTimer = timerState.value();
                    if (registeredTimer != null) {
                        ctx.timerService().deleteProcessingTimeTimer(registeredTimer);
                        timerState.clear();
                    }
                }
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<DataRecord> out) throws Exception {
            // Force-flush state array contents when maximum time barrier (50ms) expires
            List<DataRecord> currentBuffer = new ArrayList<>();
            bufferState.get().forEach(currentBuffer::add);

            if (!currentBuffer.isEmpty()) {
                TextClassifier classifier = classifierState.value();
                if (classifier != null) {
                    flushBatch(currentBuffer, classifier, ctx, out);
                }
            }
            timerState.clear();
        }

        /**
         * Converts accumulated list arrays into single multi-dimensional tensor
         * evaluations, then flattens output matrices back onto downstream streaming
         * topology.
         */
        private void flushBatch(List<DataRecord> batch, TextClassifier classifier, Context ctx,
                Collector<DataRecord> out) throws Exception {
            bufferState.clear(); // Empty state immediately to guarantee clean failure tracking
            if (batch.isEmpty())
                return;

            // Extract text vectors cleanly
            List<String> payloads = new ArrayList<>(batch.size());
            for (DataRecord r : batch) {
                payloads.add(r.data);
            }

            try {
                // Invoke vectorized tensor JNI execution step
                List<String> predictions = classifier.classifyBatch(payloads);

                // Flatten chunk allocations back onto Flink's runtime stream context
                for (int i = 0; i < batch.size(); i++) {
                    DataRecord record = batch.get(i);
                    record.target = predictions.get(i);
                    record.setSystemMetadata(STAGE_PASS_INDICATOR, "TRUE");
                    out.collect(record);
                }
            } catch (Exception e) {
                LOG.error("ONNX Micro-batch processing execution block failed. Routing items to DLQ.", e);
                for (DataRecord record : batch) {
                    ctx.output(DLQ_TAG, new FailedRecord(record, e.getMessage(), STAGE_NAME));
                }
            }
        }

        /**
         * Resolves external binary references out of S3 storage definitions via raw
         * stream channels.
         */
        private static ModelLoadingResult loadClassifierAndType(String modelName) {
            HttpURLConnection connection = null;
            try {
                LOG.info("Cache miss — downloading model metadata and binary bundle: {}{}", MINIO_BASE_URL, modelName);
                URL url = URI.create(MINIO_BASE_URL + modelName).toURL();
                connection = (HttpURLConnection) url.openConnection();
                connection.setRequestMethod("GET");
                connection.connect();

                if (connection.getResponseCode() != HttpURLConnection.HTTP_OK) {
                    throw new RuntimeException("HTTP " + connection.getResponseCode() + " when downloading model");
                }

                // Gather target meta attributes bound inside the object manifest structure
                ModelManifest modelManifest = getManifest(connection);
                ModelType detectedType = modelManifest.type() != null ? modelManifest.type() : ModelType.ONNX;

                try (InputStream is = connection.getInputStream()) {
                    TextClassifier classifier = CLASSIFIER_FACTORY.createClassifier(modelManifest, is);
                    return new ModelLoadingResult(classifier, detectedType);
                }
            } catch (Exception e) {
                LOG.error("Failed to load model '{}' from MinIO", modelName, e);
                throw new RuntimeException("Model load failed for: " + modelName, e);
            } finally {
                if (connection != null)
                    connection.disconnect();
            }
        }

        private static ModelManifest getManifest(HttpURLConnection connection) {
            String modelTypeS = connection.getHeaderField("x-amz-meta-model-type");
            ModelType modelType = (modelTypeS != null) ? ModelType.valueOf(modelTypeS.toUpperCase().trim()) : null;
            String version = connection.getHeaderField("x-amz-meta-version");
            String language = connection.getHeaderField("x-amz-meta-language");
            String tokenizerType = connection.getHeaderField("x-amz-meta-tokenizer-type");
            Map<String, String> id2label = Id2LabelParser.parseHeader(connection.getHeaderField("x-amz-meta-labels"));
            return new ModelManifest(modelType, version, language, tokenizerType, id2label, Map.of());
        }

        // Lightweight internal pointer abstraction structure
        private static class ModelLoadingResult {
            final TextClassifier classifier;
            final ModelType modelType;

            ModelLoadingResult(TextClassifier classifier, ModelType modelType) {
                this.classifier = classifier;
                this.modelType = modelType;
            }
        }
    }
}