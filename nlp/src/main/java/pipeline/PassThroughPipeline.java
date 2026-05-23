package pipeline;

public class PassThroughPipeline implements PreprocessingPipeline {

    private static final long serialVersionUID = 1L;

    @Override
    public String preprocess(String text) {
        return text;
    }

    @Override
    public boolean isNormalizationRequired() {
        return false;
    }
}