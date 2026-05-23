package services;

import model.ModelType;

public class OnnxModelValidator implements ModelValidator {

    @Override
    public void validate(ZipArtifact artifact) throws Exception {
        if (artifact.getManifest().type() != ModelType.ONNX) {
            throw new IllegalArgumentException("Invalid type for ONNX validation");
        }
        if (artifact.getConfigBytes() == null) {
            throw new IllegalArgumentException("ONNX models require config.json");
        }
        if (artifact.getTokenizerBytes() == null) {
            throw new IllegalArgumentException("ONNX models require tokenizer.json");
        }
    }
}