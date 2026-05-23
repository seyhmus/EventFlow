package classifier;

import java.util.List;

public interface TextClassifier {
    /**
     * Executes single-record synchronous inference.
     */
    String classify(String text) throws Exception;

    /**
     * Executes vectorized batch evaluation over a collected group of payloads.
     */
    List<String> classifyBatch(List<String> texts) throws Exception;
}