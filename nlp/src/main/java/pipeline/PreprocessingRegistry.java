package pipeline;

import java.io.Serializable;
import java.util.concurrent.ConcurrentHashMap;

public class PreprocessingRegistry implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final ConcurrentHashMap<String, PreprocessingPipeline> registry = new ConcurrentHashMap<>();

    static {
        registry.put("tr-zemberek", new ZemberekPipeline());
        registry.put("none", new PassThroughPipeline());
    }

    public static PreprocessingPipeline getPipeline(String key) {
        if (key == null) {
            return registry.get("none");
        }
        return registry.getOrDefault(key.toLowerCase(), registry.get("none"));
    }
}