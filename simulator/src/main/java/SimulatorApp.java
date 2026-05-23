import client.OllamaClient;
import client.SimulatedComment;
import client.SimulationManager;
import com.fasterxml.jackson.databind.ObjectMapper;
import entities.DataRecord;
import producer.KafkaPublisher;

public class SimulatorApp {

    public static void main(String[] args) {
        System.out.println("[+] Initializing EventFlow Telemetry Simulator Engine...");

        String ollamaUrl = "http://localhost:11434";
        String modelName = "gemma4";
        String kafkaBrokers = "localhost:9092";
        String targetTopic = "eventflow.ingress";

        OllamaClient ollamaClient = new OllamaClient(ollamaUrl, modelName);
        SimulationManager simulationManager = new SimulationManager(ollamaClient);
        ObjectMapper mapper = new ObjectMapper();

        try (KafkaPublisher publisher = new KafkaPublisher(kafkaBrokers, targetTopic)) {
            System.out.println("[+] Connection routes locked. Entering infinite streaming loop (3s interval)...");

            while (!Thread.currentThread().isInterrupted()) {
                try {
                    // 1. Fetch raw output from Ollama
                    String rawJson = simulationManager.fetchSimulatedPayload();

                    // 2. Parse into simulation DTO
                    SimulatedComment comment = mapper.readValue(rawJson, SimulatedComment.class);

                    // 3. Map directly to the Core Domain Entity
                    DataRecord record = new DataRecord();
                                        
                    record.sourceSystem = "OLLAMA_SIMULATOR";
                    record.sourceRecordId = record.id; // Initial record sets lineage to itself

                    // Payload mapping
                    record.author = comment.author;
                    record.source = comment.text; // Text raw input 
                    record.data = comment.text;   // Starts identical before NLP normalization modifications
                    record.language = "tr";       // Explicit language flag fixed
                    
                    // Framework transient attributes to remain empty before edge processing loop
                    record.flowId = null;
                    record.modelName = null;
                    record.target = null;

                    // 4. Stream onto the network
                    publisher.publish(record);
                    System.out.printf("[STREAM] Sent telemetry from %s: \"%s\" (Intent: %s)\n", 
                            record.author, 
                            record.source.length() > 50 ? record.source.substring(0, 50) + "..." : record.source,
                            comment.intent
                    );

                } catch (Exception e) {
                    System.err.println("[-] Error processing simulation step: " + e.getMessage());
                }

                // Throttle execution slightly to protect local system resources
                Thread.sleep(2000);
            }
        } catch (InterruptedException e) {
            System.out.println("[+] Simulator loop terminated by system request.");
        } catch (Exception e) {
            System.err.println("[CRITICAL] Simulator module encountered a fatal crash: " + e.getMessage());
        }
    }
}