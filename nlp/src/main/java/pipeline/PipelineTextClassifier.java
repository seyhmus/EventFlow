package pipeline;

import java.util.ArrayList;
import java.util.List;

import classifier.TextClassifier;

public class PipelineTextClassifier implements TextClassifier, AutoCloseable {

    private final PreprocessingPipeline pipeline;
    private final TextClassifier delegate;

    public PipelineTextClassifier(PreprocessingPipeline pipeline, TextClassifier delegate) {
        this.pipeline = pipeline;
        this.delegate = delegate;
    }

    @Override
    public String classify(String text) throws Exception {
        String input = text;
        if (pipeline.isNormalizationRequired()) {
            input = pipeline.preprocess(text);
        }
        return delegate.classify(input);
    }

    /**
     * Vectorized text processing path. Normalizes the text inputs sequentially 
     * on the heap (very fast string manipulation) and passes the cleaned collection
     * down to the underlying engine for batch execution.
     */
    @Override
    public List<String> classifyBatch(List<String> texts) throws Exception {
        if (texts == null || texts.isEmpty()) {
            return java.util.Collections.emptyList();
        }

        List<String> preprocessedTexts = new ArrayList<>(texts.size());
        
        // Step 1: Run light-weight string cleanup (regex, casing, trimming) per language rules
        for (String text : texts) {
            String input = text;
            if (pipeline.isNormalizationRequired()) {
                input = pipeline.preprocess(text);
            }
            preprocessedTexts.add(input);
        }

        // Step 2: Handoff the entire normalized list to the underlying model provider
        return delegate.classifyBatch(preprocessedTexts);
    }

    @Override
    public void close() throws Exception {
        if (delegate instanceof AutoCloseable) {
            ((AutoCloseable) delegate).close();
        }
    }
}