package pipeline;

import java.io.Serializable;

public interface PreprocessingPipeline extends Serializable {
    String preprocess(String text);
    boolean isNormalizationRequired();
}