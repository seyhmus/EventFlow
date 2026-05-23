package classifier;

import weka.classifiers.Classifier;
import weka.core.DenseInstance;
import weka.core.Instances;
import weka.core.SerializationHelper;
import weka.core.converters.ConverterUtils.DataSource;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import services.ZipArtifact;
import services.ZipParser;

public class WekaTextClassifier implements TextClassifier {

    private final Classifier classifier;
    private final Instances header;

    private final ZipParser zipParser = new ZipParser();

    public WekaTextClassifier(Classifier classifier, Instances header) {
        this.classifier = classifier;
        this.header = header;
    }

    public WekaTextClassifier(InputStream is) throws Exception {
        if (is == null) {
            throw new IllegalArgumentException("Input stream cannot be null");
        }

        ZipArtifact zipArtifact = zipParser.parse(is);
        byte[] modelBytes = zipArtifact.getModelBytes();
        byte[] arffBytes = zipArtifact.getArffBytes();
        validateArtifactPayload(modelBytes, arffBytes);

        try (InputStream modelStream = new ByteArrayInputStream(modelBytes)) {
            this.classifier = (Classifier) SerializationHelper.read(modelStream);
        }
        this.header = buildHeader(arffBytes);
    }

    private void validateArtifactPayload(byte[] modelBytes, byte[] arffBytes) {
        if (modelBytes == null || modelBytes.length == 0) {
            throw new IllegalArgumentException(
                    "Invalid deployment bundle: Missing raw serialized model (.model) file inside the ZIP archive.");
        }
        if (arffBytes == null || arffBytes.length == 0) {
            throw new IllegalArgumentException(
                    "Invalid deployment bundle: Missing dataset schema (.arff) file inside the ZIP archive.");
        }
    }

    private Instances buildHeader(byte[] arffBytes) throws Exception {
        try (InputStream arffStream = new ByteArrayInputStream(arffBytes)) {
            return buildHeader(arffStream);
        }
    }

    private Instances buildHeader(InputStream arffStream) throws Exception {
        DataSource source = new DataSource(arffStream);
        Instances header = source.getStructure();
        if (header.classIndex() == -1) {
            header.setClassIndex(header.numAttributes() - 1);
        }
        return header;
    }

    @Override
    public String classify(String text) throws Exception {
        DenseInstance instance = new DenseInstance(2);
        instance.setDataset(header);
        instance.setValue(0, text);
        double prediction = classifier.classifyInstance(instance);
        return header.classAttribute().value((int) prediction);
    }

    /**
     * Sequential execution path for traditional JVM classifiers.
     * Bypasses Weka's complex BatchPredictor dataset wrapper schemas to protect 
     * the Flink cluster from severe heap object generation and GC latency spikes.
     */
    @Override
    public List<String> classifyBatch(List<String> texts) throws Exception {
        if (texts == null || texts.isEmpty()) {
            return Collections.emptyList();
        }
        
        List<String> results = new ArrayList<>(texts.size());
        // Fast-path sequential pass: reuse single-record logic inside local stack frames
        for (String text : texts) {
            results.add(this.classify(text));
        }
        return results;
    }

    public Classifier getClassifier() {
        return classifier;
    }

    public Instances getHeader() {
        return header;
    }
}
