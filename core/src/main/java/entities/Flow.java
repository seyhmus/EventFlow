package entities;

import java.util.ArrayList;
import java.util.List;

public class Flow extends Entity {
    public Flow() {}

    public Status status = Status.ACTIVE;
    public String language = "tr";
    
    // Global Ingestion/Source
    public String sourceDataPattern = ".*"; 

    // Classification policies Pre-Processing
    public String modelName = "default.smo.model";

    // Routing rules for Post-Processing
    public List<RoutingRule> rules = new ArrayList<>();

    public static class RoutingRule {
        public String processedDataPattern = ".*";
        public String targetRequirement; // e.g., POS, NEG, etc
        public String action;             // e.g., "SAVE", "CRM", "ALERT"
        public Double minScore;           // for future metadata like influence
    }

    public enum Status { ACTIVE, INACTIVE }
}