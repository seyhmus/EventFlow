package services;

import model.ModelManifest;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public class ZipParser {

    private final ModelManifestReader manifestReader = new ModelManifestReader();

    public ZipArtifact parse(InputStream zipInputStream) throws IOException {
        byte[] modelJsonBytes = null;
        byte[] configJsonBytes = null;
        byte[] modelBytes = null;
        byte[] arffBytes = null;
        byte[] tokenizerBytes = null;

        // Wrap the provided stream in a ZipInputStream.
        // We intentionally do NOT use try-with-resources on zipInputStream itself,
        // as closing it might prematurely close the underlying connection (e.g., HTTP).
        ZipInputStream zis = new ZipInputStream(zipInputStream);
        ZipEntry entry;

        while ((entry = zis.getNextEntry()) != null) {
            if (entry.isDirectory()) {
                continue;
            }

            String name = entry.getName();
            byte[] content = readAllBytes(zis);

            if (name.equals("model.json")) {
                modelJsonBytes = content;
            } else if (name.equals("config.json")) {
                configJsonBytes = content;
            } else if (name.endsWith(".model") || name.endsWith(".onnx")) {
                modelBytes = content;
            } else if (name.endsWith(".arff")) {
                arffBytes = content;
            } else if (name.equals("tokenizer.json")) {
                tokenizerBytes = content;
            }
            zis.closeEntry();
        }

        // Delegate manifest parsing using the collected byte arrays
        ModelManifest manifest = manifestReader.read(modelJsonBytes, configJsonBytes);

        if (modelBytes == null) {
            throw new IllegalArgumentException("Missing model file (.model or .onnx) in the zip artifact");
        }

        return new ZipArtifact(manifest, modelBytes, arffBytes, tokenizerBytes, configJsonBytes);
    }

    public ZipArtifact parse(Path zipFilePath) throws IOException {
        try (InputStream fis = Files.newInputStream(zipFilePath)) {
            return parse(fis);
        }
    }

    private byte[] readAllBytes(InputStream is) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] data = new byte[4096];
        int nRead;
        while ((nRead = is.read(data, 0, data.length)) != -1) {
            buffer.write(data, 0, nRead);
        }
        return buffer.toByteArray();
    }
}