package main;

import java.util.Locale;
import java.util.stream.Stream;

import model.TurkishTextNormalizer;
import classifier.WekaModelTrainer;
import weka.core.Instance;
import weka.core.Instances;

/**
 * Experimentation utilities for evaluating preprocessing configurations
 */
public class HyperparameterTuner {

    // -------------------------------------------------------------------
    // Combinatorial experimentation
    // -------------------------------------------------------------------
    public static void combinatorialExperimentation(Instances instances) throws Exception {
        int steps = 5;
        int max = (1 << steps) - 1;

        for (int stepId = 0; stepId <= max; stepId++) {
            // Her döngüde verinin orijinal halini korumak için derin kopyasını (deep copy) alıyoruz
            runStep(stepId, new Instances(instances));
        }
    }

    static void runStep(int stepId, Instances instances) throws Exception {
        String config = String.format(
                "%" + 5 + "s",
                Integer.toBinaryString(stepId)
        ).replace(' ', '0');

        runStep(instances, config);
    }

    static void runStep(Instances instances, String config) throws Exception {
        System.out.println("==================================================");
        System.out.println("Processing config: " + config);

        // 1. Ön işlemeyi (Preprocessing) bu konfigürasyon bitlerine göre tetikle
        Instances preprocessedData = preProcess(instances, config);

        // 2. KRİTİK DÖNÜŞÜM: Weka Instances nesnesini, yeni akıllı sistemin beklediği 
        // Stream<String> formatına dönüştürüyoruz (ID \t LABEL \t TEXT biçiminde)
        Stream<String> linesStream = preprocessedData.stream().map(ins -> {
            // Sınıf özniteliğinin (Label) string değerini al (Örn: POS, NEG)
            String label = ins.stringValue(ins.classIndex());
            // Ham metin verisini al
            String text = ins.stringValue(0);
            // Benzersiz bir ID simüle ederek tab tabanlı formatı (TSV) oluştur
            return java.util.UUID.randomUUID().toString() + "\t" + label + "\t" + text;
        });

        try {
            // 3. YENİ MOTORU ÇAĞIRMA: ModelTrainer yerine projedeki yeni asenkron WekaModelTrainer'ı tetikliyoruz
            // Bu çağrı içeride Cross-Validation çalıştırır ve başarı metriklerini hesaplar.
            String temporaryModelName = "exp_config_" + config;
            WekaModelTrainer.TrainingOutput output = WekaModelTrainer.trainAsZip(linesStream, temporaryModelName);

            // 4. Bu konfigürasyonun başarı sonuçlarını ekrana yazdırıyoruz
            System.out.println("\n--- Experiment Step Results [" + config + "] ---");
            System.out.printf("Generated Package Size: %.2f KB%n", (output.zipBytes().length / 1024.0));
            output.metrics().forEach((k, v) -> System.out.printf("  -> %s: %s%n", k, v));
            
        } catch (Exception e) {
            System.err.println("!!! Pipeline evaluation failed for config " + config + " !!!");
            e.printStackTrace();
        }
    }

    // -------------------------------------------------------------------
    // Configurable preprocessing
    // -------------------------------------------------------------------

    /*
     * Config bits:
     *
     * 1 -> HTML entity normalization
     * 2 -> emoticon normalization + weight boost
     * 3 -> social text normalization
     * 4 -> spell correction
     * 5 -> lemmatization
     */
    public static Instances preProcess(Instances instances, String config) {
        instances.forEach(instance -> preProcess(instance, config));
        return instances;
    }

    public static Instance preProcess(Instance instance, String config) {
        String text = instance.stringValue(0);
        text = text.toLowerCase(new Locale("tr", "TR"));

        int i = 0;
        try {
            if (config.charAt(i++) == '1') {
                text = TurkishTextNormalizer.instance.replaceHTMLEntities(text);
            }

            // DÜZELTME: İkinci sıradaki bit '1' ise social text normalization çalışmalı (Eski kodda kopyalama hatası vardı)
            if (config.charAt(i++) == '1') {
                text = TurkishTextNormalizer.instance.normalizeSocialSignals(text);
            }

            if (config.charAt(i++) == '1') {
                if (TurkishTextNormalizer.instance.containsEmoticon(text)) {
                    instance.setWeight(1.5);
                }
            }

            if (config.charAt(i++) == '1') {
                text = TurkishTextNormalizer.instance.spellCorrect(text);
            }

            if (config.charAt(i++) == '1') {
                text = TurkishTextNormalizer.instance.lemmatize(text);
            }

        } catch (IndexOutOfBoundsException ignored) {
        }

        text = TurkishTextNormalizer.instance.removeExtraSpaces(text);
        instance.setValue(0, text);

        return instance;
    }
}