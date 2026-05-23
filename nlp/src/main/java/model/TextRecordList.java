package model;

import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class TextRecordList extends ArrayList<TextRecord> {

    public Map<String, List<TextRecord>> groupByTarget() {
        return stream().collect(Collectors.groupingBy(tr -> tr.target));
    }

    public TextRecordList preprocess() {
        this.forEach(record -> record.data = TurkishTextNormalizer.instance.preprocess(record.data));
        return this;
    }

    public TextRecordList read(Stream<String> lines) {
        lines.forEach(line -> {
            if (line == null || line.trim().isEmpty()) {
                return;
            }
            
            // CSV, TSV veya Excel CSV (Semicolon) ayrımını akıllıca tespit etme
            String separator = "\t"; // Varsayılan TSV
            if (line.contains("\t")) {
                separator = "\t";
            } else if (line.contains(";")) {
                separator = ";";
            } else if (line.contains(",")) {
                separator = ",";
            }

            String[] tokens = line.split(separator);
            // Standart şema: [RecordID / Name, Target/Label, Content/Data]
            if (tokens.length >= 3) {
                TextRecord record = new TextRecord();
                record.name = tokens[0].trim();
                record.target = tokens[1].trim();
                record.data = tokens[2].trim();
                record.source = record.data;
                this.add(record);
            }
        });
        return this;
    }
}