package resources;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.core.MediaType;

import org.jboss.resteasy.reactive.RestForm;
import org.jboss.resteasy.reactive.RestStreamElementType;
import org.jboss.resteasy.reactive.multipart.FileUpload;

import cache.FlowStore;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Message;

import entities.DataRecord;
import io.smallrye.mutiny.Multi;
import io.smallrye.reactive.messaging.annotations.Broadcast;
import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;

@Path("/api/stream")
public class KafkaResource {

    // Consume from Kafka and stream to the browser via SSE
    @Channel("alerts-in")
    @Broadcast
    Multi<DataRecord> alerts;

    // Use an Emitter to send data to Kafka
    @Channel("source-out")
    Emitter<DataRecord> recordEmitter;

    @Inject
    FlowStore flowStore;

    /*
     * end point retrieving the processed text records and sending to a server sent
     * event
     */
    @GET
    @Produces(MediaType.SERVER_SENT_EVENTS)
    @RestStreamElementType(MediaType.APPLICATION_JSON)
    public Multi<DataRecord> stream() {
        return alerts;
    }

    @POST
    @Consumes(MediaType.MULTIPART_FORM_DATA)
    public void emitInstances(
            @RestForm("file") FileUpload file,
            @RestForm("flowId") String flowId) throws IOException {

        char discoveredDelimiter = '\u0000'; // Default to raw text (no splitting)

        try (BufferedReader scanner = Files.newBufferedReader(file.filePath(),
                java.nio.charset.StandardCharsets.UTF_8)) {
            String line1 = scanner.readLine();
            String line2 = scanner.readLine();

            if (line1 != null) {
                // Count occurrences of tabs and commas
                int tabsL1 = line1.split("\t", -1).length;
                int commasL1 = line1.split(",", -1).length;

                int tabsL2 = line2 != null ? line2.split("\t", -1).length : 0;
                int commasL2 = line2 != null ? line2.split(",", -1).length : 0;

                // If tabs are present and the column structural count matches across rows, it's
                // a TSV
                if (tabsL1 > 1 && (line2 == null || tabsL1 == tabsL2)) {
                    discoveredDelimiter = '\t';
                }
                // If commas are present and structural count matches across rows, it's a CSV
                else if (commasL1 > 1 && (line2 == null || commasL1 == commasL2)) {
                    discoveredDelimiter = ',';
                }
            }
        }

        // 2. Build the CSV Engine based on the statistical discovery
        CSVFormat.Builder formatBuilder = CSVFormat.DEFAULT.builder()
                .setQuote(null) // Safe from embedded quote corruption
                .setIgnoreEmptyLines(true)
                .setTrim(true);

        if (discoveredDelimiter != '\u0000') {
            formatBuilder.setDelimiter(discoveredDelimiter);
        } else {
            // Raw text mode: Use a character that will never split natural text sentences
            formatBuilder.setDelimiter('\u0000');
        }

        CSVFormat format = formatBuilder.build();
        int lineNumber = 1;

        // 3. Process the stream
        try (BufferedReader reader = Files.newBufferedReader(file.filePath(), java.nio.charset.StandardCharsets.UTF_8);
                CSVParser csvParser = new CSVParser(reader, format)) {

            for (CSVRecord csvRecord : csvParser) {
                int columnCount = csvRecord.size();

                if (columnCount == 0) {
                    lineNumber++;
                    continue;
                }

                String firstColumn = csvRecord.get(0);

                // Strip out BOM markers (\uFEFF) if present at line 1
                if (lineNumber == 1 && firstColumn.startsWith("\uFEFF")) {
                    firstColumn = firstColumn.substring(1);
                }

                if (columnCount == 1 && firstColumn.isEmpty()) {
                    lineNumber++;
                    continue;
                }

                DataRecord record = new DataRecord();
                record.flowId = flowId;
                record.createdBy = file.fileName();
                record.language = flowStore.get(flowId).language;
                record.modelName = flowStore.get(flowId).modelName;

                if (columnCount == 1) {
                    record.name = String.valueOf(lineNumber);
                    record.source = firstColumn;
                    record.data = firstColumn;
                } else {
                    record.name = firstColumn;
                    String lastColumn = csvRecord.get(columnCount - 1);
                    record.source = lastColumn;
                    record.data = lastColumn;
                }

                recordEmitter.send(Message.of(record).addMetadata(
                        OutgoingKafkaRecordMetadata.builder()
                                .withKey(flowId)
                                .build()));

                lineNumber++;
            }
        }
    }
}
