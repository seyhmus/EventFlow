package services;

import model.ModelManifest;

public class ZipArtifact {
    private final ModelManifest manifest;
    private final byte[] modelBytes;
    private final byte[] arffBytes;
    private final byte[] tokenizerBytes;
    private final byte[] configBytes;

    public ZipArtifact(ModelManifest manifest, byte[] modelBytes, byte[] arffBytes, byte[] tokenizerBytes, byte[] configBytes) {
        this.manifest = manifest;
        this.modelBytes = modelBytes;
        this.arffBytes = arffBytes;
        this.tokenizerBytes = tokenizerBytes;
        this.configBytes = configBytes;
    }

    public ModelManifest getManifest() {
        return manifest;
    }

    public byte[] getModelBytes() {
        return modelBytes;
    }

    public byte[] getArffBytes() {
        return arffBytes;
    }

    public byte[] getTokenizerBytes() {
        return tokenizerBytes;
    }

    public byte[] getConfigBytes() {
        return configBytes;
    }
}