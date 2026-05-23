package classifier;

import model.ModelManifest;

import java.io.InputStream;

public interface TextClassifierFactory {
/**
     * Creates a ready-to-use TextClassifier from a ZIP deployment bundle.
     * The factory is responsible for reading the bundle manifest, unpacking
     * the correct model type, and wiring the preprocessing pipeline.
     *
     * @param language  value of the x-amz-meta-language header
     * @param id2label  label map parsed from x-amz-meta-labels
     * @param zipBytes  raw ZIP bytes downloaded from object storage
     */
    TextClassifier createClassifier(
        ModelManifest modelManifest,
        InputStream is) throws Exception;

}