package services;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import model.ModelManifest;
import model.ModelType;

import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

public class ModelManifestReader {

    private final ObjectMapper mapper = new ObjectMapper();

    public ModelManifest read(byte[] modelJsonBytes, byte[] configJsonBytes) throws IOException {
        ModelType type = ModelType.WEKA;
        String version = "1.0.0";
        String language = "none";
        String tokenizerType = "none";
        Map<String, String> id2label = new HashMap<>();
        Map<String, String> properties = new HashMap<>();

        if (modelJsonBytes != null) {
            JsonNode root = mapper.readTree(modelJsonBytes);
            if (root.has("type")) {
                type = ModelType.valueOf(root.get("type").asText().toUpperCase());
            }
            if (root.has("version")) {
                version = root.get("version").asText();
            }
            if (root.has("language")) {
                language = root.get("language").asText();
            }
            if (root.has("properties")) {
                Iterator<Map.Entry<String, JsonNode>> fields = root.get("properties").fields();
                while (fields.hasNext()) {
                    Map.Entry<String, JsonNode> entry = fields.next();
                    properties.put(entry.getKey(), entry.getValue().asText());
                }
            }
        }

        if (configJsonBytes != null) {
            type = ModelType.ONNX;
            JsonNode root = mapper.readTree(configJsonBytes);
            if (root.has("model_type")) {
                tokenizerType = root.get("model_type").asText();
            }
            if (root.has("id2label")) {
                Iterator<Map.Entry<String, JsonNode>> fields = root.get("id2label").fields();
                while (fields.hasNext()) {
                    Map.Entry<String, JsonNode> entry = fields.next();
                    id2label.put(entry.getKey(), entry.getValue().asText());
                }
            }
        }

        return new ModelManifest(type, version, language, tokenizerType, id2label, properties);
    }
}