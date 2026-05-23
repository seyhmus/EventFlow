package classifier;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class Id2LabelParser implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * Parses the x-amz-meta-labels HTTP header value into an id→label map.
     * Expected format: "0:POSITIVE,1:NEGATIVE"
     *
     * Returns an empty map if the header is absent or malformed.
     */
    public static Map<String, String> parseHeader(String encoded) {
        if (encoded == null || encoded.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> map = new HashMap<>();
        for (String pair : encoded.split(",")) {
            String[] kv = pair.split(":");
            if (kv.length == 2) {
                map.put(kv[0].trim(), kv[1].trim());
            }
        }
        return map;
    }

    /**
     * Looks up a label by its numeric index in the id→label map.
     * Falls back to the raw index string if the map is absent or has no entry.
     */
    public static String getLabel(Map<String, String> id2label, int index) {
        if (id2label == null || id2label.isEmpty()) {
            return String.valueOf(index);
        }
        String key = String.valueOf(index);
        return id2label.getOrDefault(key, String.valueOf(index));
    }
}