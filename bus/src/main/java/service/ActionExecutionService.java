package service;

import entities.DataRecord;
import entities.Flow;
import io.quarkus.logging.Log;
import io.smallrye.reactive.messaging.annotations.Blocking;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.jms.JMSException;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Incoming;

import cache.FlowStore;
import websockets.RecordEndpoint;

@ApplicationScoped
public class ActionExecutionService {

    @Inject
    JMSService messageService;

    @Inject
    FlowStore flowStore;

    @Channel("alerts-out")
    Emitter<DataRecord> alertEmitter;

    @Inject
    ScyllaService scyllaService;

    Map<String, Pattern> patternProvider = new ConcurrentHashMap<>();

    @Incoming("classify-in")
    @Blocking
    public void route(DataRecord record) {

        Flow flow = flowStore.get(record.flowId);

        if (flow == null) {
            // Log.warnv("Flow data not found in cache for ID ${0} while processing record with ID ${1}", record.flowId, record.id);
            throw new IllegalStateException("[STEP: FETCH_FLOW] Flow data not found yet for ID: " + record.flowId);
        }

        try {
            record.resolveActions(flow, regex -> patternProvider.computeIfAbsent(regex, Pattern::compile));
        } catch (Exception e) {
            throw new RuntimeException("[STEP: RESOLVE_ACTIONS] Failed parsing patterns", e);
        }

        for (String action : record.actions) {
            switch (action) {
                case "SAVE" -> {
                    scyllaService.put(record);
                }
                case "CRM" -> {
                    try {
                        messageService.publish(record);
                    } catch (JMSException e) {
                        throw new RuntimeException("[STEP: EXECUTE_ACTION_CRM] Failed to publish to CRM Ticket Queue", e);
                    }
                }
                case "ALERT" -> {
                    try {
                        // toCompletableFuture().join() forces the method to wait for Kafka ACK
                        // on the alerts-out topic before moving forward.
                        alertEmitter.send(record).toCompletableFuture().join();
                    } catch (Exception e) {
                        throw new RuntimeException("[STEP: EXECUTE_ACTION_ALERT] Failed to emit alert to alerts-out topic", e);
                    }
                }
                case "SOCKET" -> {
                    try {
                        RecordEndpoint.send(record);
                    } catch (Exception e) {
                        Log.error("Failed to send record over WebSocket endpoint", e);
                    }
                }
                
                default -> Log.warn("Encountered unknown or unhandled action: " + action);
            }
            // Handle or log unknown actions
        }
    }
}
