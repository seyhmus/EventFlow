package classifier;

import weka.classifiers.Classifier;
import weka.classifiers.Evaluation;
import weka.classifiers.functions.SMO;
import weka.classifiers.meta.FilteredClassifier;
import weka.core.Attribute;
import weka.core.Instances;
import weka.core.SelectedTag;
import weka.core.tokenizers.NGramTokenizer;
import weka.filters.unsupervised.attribute.StringToWordVector;

import java.io.ByteArrayOutputStream;
import java.util.*;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import model.TextRecord;
import model.TextRecordList;

public class WekaModelTrainer {

    public record TrainingOutput(byte[] zipBytes, Map<String, String> metrics) {}

    public static TrainingOutput trainAsZip(Stream<String> lines, String modelName) throws Exception {
        // 1. Read data and clean up
        var instanceList = new TextRecordList().read(lines).preprocess();
        var instances = toWekaInstances(instanceList);
        instances.setClassIndex(1);

        // 2. Filtred SMO Classifier
        FilteredClassifier classifier = new FilteredClassifier();
        classifier.setFilter(getWordVectorFilter(instances.numInstances()));
        classifier.setClassifier(new SMO());
        classifier.buildClassifier(instances);

        // 3. Cross-Validation Metrics
        Evaluation eval = new Evaluation(instances);
        eval.crossValidateModel(classifier, instances, 10, new java.util.Random(1));

        Map<String, String> metrics = new HashMap<>();
        metrics.put("accuracy", String.valueOf(eval.pctCorrect()));
        metrics.put("precision", String.valueOf(eval.weightedPrecision()));
        metrics.put("recall", String.valueOf(eval.weightedRecall()));
        metrics.put("trainedAt", java.time.LocalDateTime.now().toString());

        // 4. Create zipped package for saving into Object Store
        byte[] zipBytes = createModelZip(classifier, instances.stringFreeStructure(), modelName);

        return new TrainingOutput(zipBytes, metrics);
    }

    private static byte[] createModelZip(Classifier classifier, Instances header, String modelName) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ZipOutputStream zos = new ZipOutputStream(baos)) {
            
            // a. model.json
            String modelJson = String.format(
                "{\n  \"type\": \"WEKA\",\n  \"version\": \"1.0.0\",\n  \"language\": \"tr-zemberek\",\n  \"properties\": {\"name\": \"%s\"}\n}", 
                modelName
            );
            zos.putNextEntry(new ZipEntry("model.json"));
            zos.write(modelJson.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            zos.closeEntry();

            // b. Serialized Raw Weka model (.model)
            zos.putNextEntry(new ZipEntry(modelName + ".model"));
            ByteArrayOutputStream modelBos = new ByteArrayOutputStream();
            weka.core.SerializationHelper.write(modelBos, classifier);
            zos.write(modelBos.toByteArray());
            zos.closeEntry();

            // c. Model ARFF Header (.arff)
            zos.putNextEntry(new ZipEntry(modelName + ".arff"));
            zos.write(header.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            zos.closeEntry();
        }
        return baos.toByteArray();
    }

    private static Instances toWekaInstances(TextRecordList records) {
        Set<String> labels = records.groupByTarget().keySet();
        ArrayList<String> uniqueLabels = new ArrayList<>(labels);
        if (uniqueLabels.isEmpty()) {
            uniqueLabels.add("POSITIVE");
            uniqueLabels.add("NEGATIVE");
        }

        ArrayList<Attribute> attInfo = new ArrayList<>();
        attInfo.add(new Attribute("text", (List<String>) null)); 
        attInfo.add(new Attribute("label", uniqueLabels));      
        
        Instances instances = new Instances("GenericModel", attInfo, 0);
        for (TextRecord rec : records) {
            weka.core.DenseInstance instance = new weka.core.DenseInstance(2);
            instance.setValue(attInfo.get(0), rec.data);
            instance.setValue(attInfo.get(1), rec.target);
            instances.add(instance);
        }
        return instances;
    }

    private static StringToWordVector getWordVectorFilter(int count) {
        int ngrams = count > 5000 ? 3 : (count < 100 ? 1 : 2);
        int wordsToKeep = count > 5000 ? 5000 : (count < 100 ? 500 : 1000);

        StringToWordVector filter = new StringToWordVector();
        filter.setIDFTransform(true);
        filter.setTFTransform(true);
        filter.setAttributeIndices("first");
        filter.setNormalizeDocLength(new SelectedTag(StringToWordVector.FILTER_NORMALIZE_ALL, StringToWordVector.TAGS_FILTER));
        filter.setOutputWordCounts(true);

        NGramTokenizer tokenizer = new NGramTokenizer();
        tokenizer.setNGramMinSize(1);
        tokenizer.setNGramMaxSize(Math.max(1, ngrams));
        filter.setTokenizer(tokenizer);
        filter.setWordsToKeep(wordsToKeep);
        filter.setMinTermFreq(2);
        return filter;
    }
}