package entities;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonView;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import util.SerializationViews;
import util.Ulid;

import java.io.IOException;
import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * @author seyhmus
 * 
 */
public abstract class Entity implements Serializable {

    static final ObjectMapper mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
            false);

    public String id, name, createdBy;

    public long createdAt;

    // --- 1. SYSTEM OPERATIONAL METADATA BOUNDARY ---
    // Isolated strictly to internal Flink <-> Kafka <-> Quarkus transport loops.
    // Omitted entirely when saving public records or generating storage blobs.
    @JsonView(SerializationViews.ClusterInternal.class)
    public Map<String, String> systemMetadata = new HashMap<>();

    // --- 2. BUSINESS / DOMAIN ENRICHMENT PROPERTIES ---
    // Publicly accessible metadata added during execution (e.g., scoring metrics, enrichment data).
    // Because it has no restrictive @JsonView, it serializes for BOTH internal and public targets.
    public Map<String, String> properties = new HashMap<>();

    public Entity() {
        this.id = Ulid.generate();
        this.createdAt = System.currentTimeMillis();
    }

    public void setSystemMetadata(String key, String value) {
        if (this.systemMetadata == null) {
            this.systemMetadata = new HashMap<>();
        }
        this.systemMetadata.put(key, value);
    }

    public String getSystemMetadata(String key) {
        return this.systemMetadata != null ? this.systemMetadata.get(key) : null;
    }

    public void setProperty(String key, String value) {
        if (this.properties == null) {
            this.properties = new HashMap<>();
        }
        this.properties.put(key, value);
    }

    public String getProperty(String key) {
        return this.properties != null ? this.properties.get(key) : null;
    }

    @JsonIgnore
    public String className() {
        return this.getClass().getSimpleName();
    }

    public synchronized static <T extends Entity> T fromJSON(String content, Class<T> C) throws IOException {
        return mapper.readValue(content, C);
    }

    public String toJSON() {
        try {
            return mapper.writeValueAsString(this);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

    // Explicitly used when saving pristine records to databases or exporting to public endpoints
    public String toJSON(Class<?> serializationView) {
        try {
            return mapper.writerWithView(serializationView).writeValueAsString(this);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public String toString() {
        return id;
    }

}
