package main;

import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtSession;
import classifier.WekaModelTrainer;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

public class Main {

    static final String DATA_TRAIN = "data/train.tsv";
    static final String DATA_TEST = "data/test.tsv";
    static final String DATA_TELEKOM = "data/telekom.txt";

    static final String ONNX_PATH = "nlp/models/onnx-quantized";

    public static void main(String[] args) throws Exception {

        // Senaryo 1: Yeni Akıllı Format Okuyuculu Asenkron Mimariyle Uyumlu WEKA
        // System.out.println("--- WEKA Training Scenario Started ---");
        // trainWekaAsynchronousStyle(DATA_TELEKOM, "telekom_v1");

        // Senaryo 2: ONNX Batch Tahmin ve Değerlendirme (Optimized)
        // System.out.println("\n--- ONNX Inference Scenario Started ---");
        // predictBatchOnnxOptimized(DATA_TELEKOM);
    }

    // private static void verifyTokenizerImplementation() throws Exception {
    //     System.out.println("\n=== TOKENIZER VALIDATION RUN ===");

    //     // 1. Point this to the location of your tokenizer.json file
    //     String tokenizerJsonPath = "nlp/models/onnx-quantized/tokenizer.json";
    //     byte[] jsonBytes = Files.readAllBytes(Paths.get(tokenizerJsonPath));

    //     // 2. Instantiate DJL Hugging Face Tokenizer (The Original Source of Truth)
    //     HuggingFaceTokenizer djlTokenizer = HuggingFaceTokenizer.newInstance(
    //             new java.io.ByteArrayInputStream(jsonBytes), java.util.Collections.emptyMap());

    //     // 3. Instantiate your Pure Java BertTokenizer using Jackson
    //     ObjectMapper mapper = new ObjectMapper();
    //     Map<String, Integer> extractedVocab = new HashMap<>();
    //     JsonNode rootNode = mapper.readTree(jsonBytes);
    //     JsonNode vocabNode = rootNode.path("model").path("vocab");
    //     if (vocabNode.isObject()) {
    //         vocabNode.fields().forEachRemaining(entry -> {
    //             if (entry.getValue().isInt()) {
    //                 extractedVocab.put(entry.getKey(), entry.getValue().asInt());
    //             }
    //         });
    //     }
    //     BertTokenizer javaTokenizer = new BertTokenizer(extractedVocab);

    //     // 4. Test sentences to validate
    //     String[] testSentences = {
    //             "Hello world, this is a tokenizer verification test!",
    //             "Testing punctuation marks: hello... world? yes! 123.",
    //             "A long complex word like tokenization or transformer blocks."
    //     };

    //     int totalPassed = 0;
    //     for (String sample : testSentences) {
    //         // Run native DJL tokenizer
    //         long[] djlIds = djlTokenizer.encode(sample).getIds();

    //         // Run your pure Java BertTokenizer
    //         int[] javaIntIds = javaTokenizer.tokenizeToIds(sample);
    //         long[] javaIds = Arrays.stream(javaIntIds).mapToLong(i -> i).toArray();

    //         // Compare arrays
    //         boolean matches = Arrays.equals(djlIds, javaIds);
    //         System.out.println("\nText: \"" + sample + "\"");
    //         System.out.println("-> DJL Native IDs: " + Arrays.toString(djlIds));
    //         System.out.println("-> Java Pure IDs:  " + Arrays.toString(javaIds));
    //         System.out.println("-> Exact Match?    " + (matches ? "✅ YES" : "❌ NO"));

    //         if (matches)
    //             totalPassed++;
    //     }

    //     System.out.println("\nValidation Finished: " + totalPassed + "/" + testSentences.length + " match exactly.");
    //     System.out.println("================================\n");

    //     // Clean up
    //     djlTokenizer.close();
    //     javaTokenizer.close();
    // }

    /**
     * Refactored: Yeni WekaModelTrainer sınıfını kullanarak veriyi asenkron
     * mimarideki gibi eğitir
     * ve çıktı olarak enclosed deployment paketini (ZIP) simüle eder.
     */
    public static void trainWekaAsynchronousStyle(String trainFile, String modelName) {
        try {
            long totalStartTime = System.currentTimeMillis();

            // 1. Yeni akıllı satır/format okuyucumuz ile dosyayı Stream olarak besleme
            System.out.println("Phase 1: Loading & Preprocessing (Smart CSV/TSV Reader)...");
            try (Stream<String> lines = Files.lines(Paths.get(trainFile))) {

                // 2. Yeni WekaModelTrainer'ı tetikleme (İçeride Cross-Validation ve Metrik
                // hesaplama dahil)
                System.out.println("Phase 2 & 3: Executing WekaModelTrainer Pipeline...");
                WekaModelTrainer.TrainingOutput output = WekaModelTrainer.trainAsZip(lines, modelName);

                // 3. Çıktıları ve başarı metriklerini konsola basma
                System.out.println("\n=== Training Completed ===");
                System.out.printf("Enclosed ZIP Size : %.2f KB%n", (output.zipBytes().length / 1024.0));
                System.out.println("Generated Metrics:");
                output.metrics().forEach((k, v) -> System.out.printf("  -> %s: %s%n", k, v));
            }

            long totalDuration = System.currentTimeMillis() - totalStartTime;
            System.out.printf("%n=== TOTAL EXECUTION TIME: %.2f seconds ===%n", (totalDuration / 1000.0));

        } catch (Exception e) {
            System.err.println("!!! Training execution failed !!!");
            e.printStackTrace();
        }
    }

    /**
     * Refactored: ONNX Runtime çıkarım sürecini yeni OnnxTextClassifier mantığına
     * ve OnnxEvaluator performans raporlama yapısına bağlar.
     */
    public static void predictBatchOnnxOptimized(String filePath) throws Exception {
        final int batchSize = 32;
        OnnxEvaluator evaluator = new OnnxEvaluator();

        String modelPath = ONNX_PATH + "/model.onnx";
        String tokenizerPath = ONNX_PATH + "/tokenizer.json";

        // 1. Jackson pipeline setup to read the local tokenizer.json map natively
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        Map<String, Integer> extractedVocab = new HashMap<>();
        
        byte[] jsonBytes = Files.readAllBytes(Paths.get(tokenizerPath));
        com.fasterxml.jackson.databind.JsonNode rootNode = mapper.readTree(jsonBytes);
        com.fasterxml.jackson.databind.JsonNode vocabNode = rootNode.path("model").path("vocab");
        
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

        // 2. Instantiate your JNI-free pure Java BertTokenizer
        try (tokenizer.BertTokenizer tokenizer = new tokenizer.BertTokenizer(extractedVocab);
             OrtSession session = OrtEnvironment.getEnvironment().createSession(modelPath, new OrtSession.SessionOptions())) {

            System.out.println("ONNX Runtime Engine & Pure Java BertTokenizer initialized successfully.");

            // Geçici olarak eldeki ham veriyi okuma (Kullanıcı verisi simülasyonu)
            List<String[]> records = new ArrayList<>();
            try (BufferedReader br = new BufferedReader(new FileReader(filePath))) {
                String line;
                while ((line = br.readLine()) != null) {
                    // CSV/TSV esnek akıllı parser mantığıyla kayıtları toplama
                    String separator = line.contains("\t") ? "\t" : (line.contains(";") ? ";" : ",");
                    String[] parts = line.split(separator);
                    if (parts.length >= 3) {
                        records.add(parts);
                    }
                }
            }

            System.out.printf("Total Records Collected for Evaluation: %d%n%n", records.size());

            // Batch işleme döngüsü
            for (int i = 0; i < records.size(); i += batchSize) {
                int end = Math.min(i + batchSize, records.size());
                List<String[]> batch = records.subList(i, end);

                for (String[] record : batch) {
                    String actualLabel = record[1].trim(); // POS veya NEG standardı
                    String text = record[2].trim();

                    // 3. JNI-Free Tokenization array building
                    int[] tokenIds = tokenizer.tokenizeToIds(text);
                    
                    long[] inputIds = new long[tokenIds.length];
                    long[] attentionMask = new long[tokenIds.length];
                    long[] typeIds = new long[tokenIds.length];

                    for (int k = 0; k < tokenIds.length; k++) {
                        inputIds[k] = tokenIds[k];
                        attentionMask[k] = 1L; // 1 tells ONNX to compute attention weight for this index
                        typeIds[k] = 0L;       // Default sequence segment index 0
                    }

                    long[] shape = { 1, inputIds.length };

                    // 4. Native OnnxTensor'ların üretilmesi ve çıkarımı (Inference)
                    try (ai.onnxruntime.OnnxTensor inputIdsTensor = ai.onnxruntime.OnnxTensor.createTensor(OrtEnvironment.getEnvironment(),
                            java.nio.LongBuffer.wrap(inputIds), shape);
                         ai.onnxruntime.OnnxTensor attentionMaskTensor = ai.onnxruntime.OnnxTensor.createTensor(OrtEnvironment.getEnvironment(),
                                    java.nio.LongBuffer.wrap(attentionMask), shape);
                         ai.onnxruntime.OnnxTensor tokenTypeIdsTensor = ai.onnxruntime.OnnxTensor.createTensor(OrtEnvironment.getEnvironment(),
                                    java.nio.LongBuffer.wrap(typeIds), shape)) {

                        Map<String, ai.onnxruntime.OnnxTensor> inputs = new HashMap<>();
                        inputs.put("input_ids", inputIdsTensor);
                        inputs.put("attention_mask", attentionMaskTensor);
                        inputs.put("token_type_ids", tokenTypeIdsTensor);

                        try (OrtSession.Result results = session.run(inputs)) {
                            float[][] logits = (float[][]) results.get(0).getValue();

                            // En yüksek skorlu sınıfın indeks seçimi (ArgMax logic)
                            String predicted = (logits[0][1] > logits[0][0]) ? "POS" : "NEG";
                            evaluator.addResult(actualLabel, predicted);
                        }
                    }
                }
                System.out.printf("[Evaluation Progress: %d/%d]%n", end, records.size());
            }
        }

        // Değerlendirme matrisini ekrana basma
        System.out.println(evaluator.generateReport());
    }

    // ONNX Model Evaluation Matrix Reporter
    private static class OnnxEvaluator {
        Map<String, Map<String, Integer>> matrix = new HashMap<>();
        int total = 0;

        void addResult(String actual, String predicted) {
            matrix.computeIfAbsent(actual, k -> new HashMap<>())
                    .merge(predicted, 1, Integer::sum);
            total++;
        }

        String generateReport() {
            StringBuilder sb = new StringBuilder();
            sb.append("\n=========================================\n");
            sb.append("    ONNX PIPELINE PERFORMANCE REPORT\n");
            sb.append("=========================================\n");
            sb.append(String.format("Total Evaluation Dataset Points: %d%n", total));
            sb.append("-----------------------------------------\n");

            Set<String> allLabels = new HashSet<>(matrix.keySet());
            matrix.values().forEach(m -> allLabels.addAll(m.keySet()));
            List<String> labels = new ArrayList<>(allLabels);
            Collections.sort(labels);

            sb.append(String.format("%-15s %8s %8s %8s %8s%n", "Class", "TP", "Prec%", "Rec%", "F1%"));
            sb.append("-----------------------------------------\n");

            int totalCorrect = 0;
            double sumP = 0, sumR = 0, sumF1 = 0;

            for (String lbl : labels) {
                int tp = matrix.getOrDefault(lbl, new HashMap<>()).getOrDefault(lbl, 0);
                totalCorrect += tp;

                int actualCount = matrix.getOrDefault(lbl, new HashMap<>()).values().stream()
                        .mapToInt(Integer::intValue).sum();
                int predCount = labels.stream()
                        .map(l -> matrix.getOrDefault(l, new HashMap<>()).getOrDefault(lbl, 0))
                        .mapToInt(Integer::intValue).sum();

                double p = predCount > 0 ? (100.0 * tp / predCount) : 0;
                double r = actualCount > 0 ? (100.0 * tp / actualCount) : 0;
                double f1 = (p + r) > 0 ? (2 * p * r) / (p + r) : 0;

                sumP += p;
                sumR += r;
                sumF1 += f1;

                sb.append(String.format("%-15s %8d %7.2f%% %7.2f%% %7.2f%%%n", lbl, tp, p, r, f1));
            }

            double acc = total > 0 && total > 0 ? (100.0 * totalCorrect / total) : 0;
            sb.append("-----------------------------------------\n");
            sb.append(String.format("Overall Accuracy: %.2f%%%n", acc));
            if (!labels.isEmpty()) {
                sb.append(String.format("Macro Avg       -> Prec: %.2f%% | Rec: %.2f%% | F1: %.2f%%%n",
                        sumP / labels.size(), sumR / labels.size(), sumF1 / labels.size()));
            }
            sb.append("-----------------------------------------\n");

            sb.append("\nConfusion Matrix:\n");
            sb.append(String.format("%-15s", "Actual\\Predicted"));
            labels.forEach(l -> sb.append(String.format("%12s", l)));
            sb.append("\n");

            for (String actual : labels) {
                sb.append(String.format("%-15s", actual));
                for (String pred : labels) {
                    int count = matrix.getOrDefault(actual, new HashMap<>()).getOrDefault(pred, 0);
                    sb.append(String.format("%12d", count));
                }
                sb.append("\n");
            }

            sb.append("=========================================\n");
            return sb.toString();
        }
    }
}