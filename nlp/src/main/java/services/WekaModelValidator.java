package services;

import model.ModelType;

public class WekaModelValidator implements ModelValidator {

    @Override
    public void validate(ZipArtifact artifact) throws Exception {
        if (artifact.getManifest().type() != ModelType.WEKA) {
            throw new IllegalArgumentException("Invalid type");
        }
        if (artifact.getArffBytes() == null || artifact.getArffBytes().length == 0) {
            throw new IllegalArgumentException("Weka models require an ARFF header file");
        }
    }
}