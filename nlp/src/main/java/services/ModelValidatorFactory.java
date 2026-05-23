package services;

import model.ModelType;

public class ModelValidatorFactory {

    public static ModelValidator getValidator(ModelType type) {
        if (type == null) {
            throw new IllegalArgumentException("Model type cannot be null");
        }
        
        switch (type) {
            case WEKA:
                return new WekaModelValidator();
            case ONNX:
                return new OnnxModelValidator();
            default:
                throw new UnsupportedOperationException("Unsupported model type: " + type);
        }
    }
}