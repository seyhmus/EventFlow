package model;

import java.util.Objects;

public class TextRecord implements Comparable<TextRecord> {

    public String name;      // The ID/Name of the record (Column 1)
    public String target;    // The Target Class (Column 2)
    public String data;      // The Processed/Normalized Data (Column 3)
    public String source;    // The Original Raw Data
    public String source_id; // Additional metadata ID

    public TextRecord() {
    }

    public TextRecord(String data, String target) {
        this.data = data;
        this.target = target;
        this.source = data;
    }
    
    public String getTarget() {
        return target;
    }

    @Override
    public String toString() {
        // Industry standard: ID \t Label \t Content
        return name + "\t" + target + "\t" + data;
    }

    @Override
    public int compareTo(TextRecord o) {
        return data.compareTo(o.data);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        final TextRecord other = (TextRecord) obj;
        return Objects.equals(this.data, other.data);
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.data);
    }
}