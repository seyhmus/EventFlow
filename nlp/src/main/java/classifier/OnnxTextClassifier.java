package classifier;

import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtSession;
import ai.onnxruntime.OrtSession.SessionOptions;
import ai.onnxruntime.OnnxTensor;
// import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer;
// import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer;
// import ai.djl.huggingface.tokenizers.Encoding;
import tokenizer.BertTokenizer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import services.ZipArtifact;
import services.ZipParser;
import model.ModelManifest;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ONNX-based text classifier that uses the pure-Java {@link BertTokenizer}
 * instead of DJL's HuggingFaceTokenizer, eliminating the libtokenizers.so
 * native-library conflict inside Flink's classloader hierarchy.
 *
 * Drop-in replacement for the old OnnxTextClassifier – same constructor
 * signature, same classify() method.
 */
public class OnnxTextClassifier implements TextClassifier, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(OnnxTextClassifier.class);

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final OrtEnvironment env;
    private final OrtSession session;
    // private final HuggingFaceTokenizer tokenizer;
    private final BertTokenizer tokenizer; // our own Java implementation
    private final Map<String, String> id2label;

    public OnnxTextClassifier(InputStream is, ModelManifest manifest) throws Exception {
        if (is == null) {
            throw new IllegalArgumentException("Input stream cannot be null");
        }

        ZipParser zipParser = new ZipParser();
        ZipArtifact artifact = zipParser.parse(is);
        byte[] modelBytes = artifact.getModelBytes();
        byte[] tokenizerJsonBytes = artifact.getTokenizerBytes();

        if (tokenizerJsonBytes == null || tokenizerJsonBytes.length == 0) {
            throw new IllegalArgumentException("ONNX ZIP bundle is missing tokenizer configuration.");
        }

        this.env = OrtEnvironment.getEnvironment();
        /*
         * ONNX RUNTIME THREAD POOL CONFIGURATION
         * By default, the native ONNX C++ engine allocates an internal thread pool 
         * (intra_op_num_threads) for matrix multiplication matching the system core count.
         * When Apache Flink scales up operators, scales TaskManager slots, or performs a 
         * recovery failover, multiple independent map threads will instantiate sessions.
         * Leaving this unbounded causes separate worker slots to fight over the same 
         * physical CPU cores. This triggers intense CPU thread context switching, thread 
         * starvation, and localized processor lockups that manifest as stuck/frozen nodes 
         * or erratic segment faults out of nowhere.
         * For distributed streaming pipelines running quantized inference, the standard 
         * optimization pattern is to isolate each model execution instance to exactly 
         * ONE dedicated native thread (inter/intra-op = 1). Parallelism should instead 
         * be scaled out cleanly via Flink's distributed task slots and horizontal TaskManagers.
         */
        SessionOptions options = new SessionOptions();
        options.setIntraOpNumThreads(1);
        options.setInterOpNumThreads(1);

        // Initialize session with options (added options after changing to Java based
        // BertTokenizer)
        this.session = env.createSession(modelBytes, options);
        // try {
        // this.tokenizer = HuggingFaceTokenizer.newInstance(new
        // ByteArrayInputStream(tokenizerJsonBytes), Collections.emptyMap());
        // } catch (Exception e) {
        // String snippet = "<empty>";
        // String firstChar = "<unknown>";
        // try {
        // String all = new String(tokenizerJsonBytes,
        // java.nio.charset.StandardCharsets.UTF_8);
        // snippet = all.length() > 1024 ? all.substring(0, 1024) + "..." : all;
        // firstChar = all.isEmpty() ? "<empty>" : String.valueOf(all.charAt(0));
        // } catch (Exception ex) {
        // // ignore
        // }
        // LOG.error("Tokenizer parse failed. firstChar='{}' tokenizer snippet={} ...",
        // firstChar, snippet);
        // throw new IllegalArgumentException("Failed to parse tokenizer.json for model.
        // Tokenizer content (truncated): " + snippet, e);
        // }
        try {
            Map<String, Integer> extractedVocab = new HashMap<>();
            JsonNode rootNode = MAPPER.readTree(tokenizerJsonBytes);
            JsonNode vocabNode = rootNode.path("model").path("vocab");

            if (vocabNode.isObject()) {
                vocabNode.fields().forEachRemaining(entry -> {
                    if (entry.getValue().isInt()) {
                        extractedVocab.put(entry.getKey(), entry.getValue().asInt());
                    }
                });
            }

            if (extractedVocab.isEmpty()) {
                throw new IllegalStateException("Vocabulary map parsed via Jackson came back empty.");
            }

            this.tokenizer = new BertTokenizer(extractedVocab);
            LOG.info("Pure Java BertTokenizer loaded cleanly via Jackson with {} vocabulary terms.",
                    extractedVocab.size());
        } catch (Exception e) {
            LOG.error("Failed to safely parse tokenizer.json vocabulary structure.", e);
            throw new IllegalArgumentException("Failed to load tokenizer mapping layer.", e);
        }
        this.id2label = manifest.id2label() != null ? manifest.id2label() : Collections.emptyMap();
    }

    /* 
    @Override
    public String classify(String text) throws Exception {
        // Encoding encoding = tokenizer.encode(text);
        // long[] ids = encoding.getIds();
        // long[] attentionMask = encoding.getAttentionMask();
        // long[] typeIds = encoding.getTypeIds();

        int[] tokenIds = tokenizer.tokenizeToIds(text);

        long[] ids = new long[tokenIds.length];
        long[] attentionMask = new long[tokenIds.length];
        long[] typeIds = new long[tokenIds.length];

        for (int i = 0; i < tokenIds.length; i++) {
            ids[i] = tokenIds[i];
            attentionMask[i] = 1L; // 1 tells ONNX to process this token
            typeIds[i] = 0L; // Default sequence segment index 0
        }

        long[] shape = new long[] { 1, ids.length };

        try (OnnxTensor inputIdsTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(ids), shape);
                OnnxTensor attentionMaskTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(attentionMask),
                        shape);
                OnnxTensor tokenTypeIdsTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(typeIds),
                        shape)) {

            Map<String, OnnxTensor> inputs = new HashMap<>();
            inputs.put("input_ids", inputIdsTensor);
            inputs.put("attention_mask", attentionMaskTensor);
            inputs.put("token_type_ids", tokenTypeIdsTensor);

            try (OrtSession.Result results = session.run(inputs)) {
                float[][] logits = (float[][]) results.get(0).getValue();
                int argMax = getArgMax(logits[0]);
                return Id2LabelParser.getLabel(id2label, argMax);
            }
        }
    }
    */

    @Override
    public String classify(String text) throws Exception {
        // Reuse the batch pipeline to guarantee unified preprocessing paths
        List<String> singleList = Collections.singletonList(text);
        return classifyBatch(singleList).get(0);
    }

    @Override
    public List<String> classifyBatch(List<String> texts) throws Exception {
        if (texts == null || texts.isEmpty()) {
            return Collections.emptyList();
        }

        int batchSize = texts.size();
        List<int[]> tokenizedTexts = new ArrayList<>(batchSize);
        int maxLen = 0;

        // Step 1: Subword token extraction. Compute max sequence length for matrix padding boundary.
        for (String text : texts) {
            int[] ids = tokenizer.tokenizeToIds(text);
            tokenizedTexts.add(ids);
            if (ids.length > maxLen) {
                maxLen = ids.length;
            }
        }

        // Step 2: Allocate flat continuous memory grids for ONNX C++ runtime ingestion
        long[] flatIds = new long[batchSize * maxLen];
        long[] flatAttentionMask = new long[batchSize * maxLen];
        long[] flatTypeIds = new long[batchSize * maxLen];

        // Step 3: Populate tensors. Pad shorter sentences to form a clean rectangular matrix.
        for (int i = 0; i < batchSize; i++) {
            int[] currentTokens = tokenizedTexts.get(i);
            for (int j = 0; j < maxLen; j++) {
                int index = i * maxLen + j;
                if (j < currentTokens.length) {
                    flatIds[index] = currentTokens[j];
                    flatAttentionMask[index] = 1L;  // Active token computation weight
                } else {
                    flatIds[index] = 0L;             // Standard BERT [PAD] token index
                    flatAttentionMask[index] = 0L;  // Explicitly strip padding out of attention calculations
                }
                flatTypeIds[index] = 0L;            // Single text segment tracker
            }
        }

        // Explicitly map shape configuration parameters: [Rows, Columns]
        long[] tensorShape = new long[] { batchSize, maxLen };

        // Step 4: Wrap memory segments directly into native wrappers to eliminate JNI transmission blockages
        try (OnnxTensor inputIdsTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(flatIds), tensorShape);
             OnnxTensor attentionMaskTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(flatAttentionMask), tensorShape);
             OnnxTensor tokenTypeIdsTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(flatTypeIds), tensorShape)) {

            Map<String, OnnxTensor> inputs = new HashMap<>();
            inputs.put("input_ids", inputIdsTensor);
            inputs.put("attention_mask", attentionMaskTensor);
            inputs.put("token_type_ids", tokenTypeIdsTensor);

            // Step 5: Execute hardware-accelerated vectorized inference matrix calculations
            try (OrtSession.Result results = session.run(inputs)) {
                float[][] logits = (float[][]) results.get(0).getValue();
                List<String> predictions = new ArrayList<>(batchSize);
                
                // Parse out predicted classes per row index
                for (int i = 0; i < batchSize; i++) {
                    int argMax = getArgMax(logits[i]);
                    predictions.add(Id2LabelParser.getLabel(id2label, argMax));
                }
                return predictions;
            }
        }
    }

    private int getArgMax(float[] array) {
        int maxIndex = 0;
        for (int i = 1; i < array.length; i++) {
            if (array[i] > array[maxIndex]) {
                maxIndex = i;
            }
        }
        return maxIndex;
    }

    @Override
    public void close() throws Exception {
        if (session != null) {
            session.close();
        }
        if (env != null) {
            env.close();
        }
        if (tokenizer != null) {
            tokenizer.close();
        }
    }
}