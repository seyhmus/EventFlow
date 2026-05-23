package entities;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

public class DataRecord extends Entity implements Comparable<DataRecord> {

    public String source, sourceRecordId, sourceSystem, data, flowId, modelName, author, language, target;
        
    public final Set<String> tags = new HashSet<>();

    public final Set<String> actions = new HashSet<>();

    @Override
    public String toString() {
        return flowId + "." + createdAt + "." + id;
    }

    @Override
    public int hashCode() {
        int hash = 7;
        hash = 89 * hash + Objects.hashCode(this.data);
        hash = 89 * hash + Objects.hashCode(this.flowId);
        return hash;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == null) {
            return false;
        }
        if (getClass() != obj.getClass()) {
            return false;
        }
        final DataRecord other = (DataRecord) obj;
        if (!Objects.equals(this.data, other.data)) {
            return false;
        }
        return Objects.equals(this.flowId, other.flowId);
    }

    @Override
    public int compareTo(DataRecord o) {
        return this.data.compareTo(o.data);
    }

    public Set<String> resolveActions(Flow flow, Function<String, Pattern> patternProvider) {
        // Take no action if flow is missing or INACTIVE
        if (flow == null || flow.status == Flow.Status.INACTIVE) {
            return actions;
        }
        
        // Global Metadata check (Language)
        if (language != null && !language.equalsIgnoreCase(flow.language)) {
            return actions; // Empty set = drop/ignore
        }

        // Evaluate each rule independently (Rule-based routing)
        for (Flow.RoutingRule rule : flow.rules) {

            // Check Classification Target (e.g., Sentiment == 1)
            if (rule.targetRequirement != null && !rule.targetRequirement.equals(this.target)) {
                continue;
            }

            // Check Processed Pattern match
            if (rule.processedDataPattern != null && !rule.processedDataPattern.equals(".*")) {
                if (!patternProvider.apply(rule.processedDataPattern).matcher(this.data).matches()) {
                    continue;
                }
            }

            // Placeholder for future metadata (Influence Score > 0.9)
            // if (match && rule.minScore != null && this.influenceScore < rule.minScore) match = false;

            actions.add(rule.action);
        }

        return actions;
    }

}
