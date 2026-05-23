package model;

import java.io.Serializable;
import java.util.Map;

public record ModelConfig(
    ModelType type,
    String version,
    String language,
    Map<String, String> properties
) implements Serializable {}