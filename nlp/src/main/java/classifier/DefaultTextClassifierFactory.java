package classifier;

import java.io.InputStream;

import model.ModelManifest;
import pipeline.PreprocessingPipeline;
import pipeline.PreprocessingRegistry;
import pipeline.PipelineTextClassifier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DefaultTextClassifierFactory implements TextClassifierFactory {

    private static final Logger LOG = LoggerFactory.getLogger(DefaultTextClassifierFactory.class);

    @Override
    public TextClassifier createClassifier(
            ModelManifest manifest,
            InputStream is) throws Exception {

        PreprocessingPipeline pipeline = PreprocessingRegistry.getPipeline(manifest.language());

        switch (manifest.type()) {
            case ONNX:
                LOG.info("ZIP bundle contains ONNX model — unpacking...");
                OnnxTextClassifier onnxClassifier = new OnnxTextClassifier(is, manifest);
                return new PipelineTextClassifier(pipeline, onnxClassifier);

            case WEKA:
            default:
                LOG.info("ZIP bundle contains WEKA model — unpacking...");
                WekaTextClassifier wekaClassifier = new WekaTextClassifier(is);
                return new PipelineTextClassifier(pipeline, wekaClassifier);
        }
    }

}