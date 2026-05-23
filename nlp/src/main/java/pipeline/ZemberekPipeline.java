package pipeline;

import model.TurkishTextNormalizer;

public class ZemberekPipeline implements PreprocessingPipeline {

    private static final long serialVersionUID = 1L;

    @Override
    public String preprocess(String text) {
        return TurkishTextNormalizer.instance.preprocess(text);
    }

    @Override
    public boolean isNormalizationRequired() {
        return true;
    }
}