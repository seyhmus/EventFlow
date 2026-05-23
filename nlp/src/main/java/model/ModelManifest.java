package model;

import java.io.Serializable;
import java.util.Map;

public record ModelManifest(
    ModelType type,
    String version,
    String language,
    String tokenizerType,
    Map<String, String> id2label,
    Map<String, String> properties
) implements Serializable {}