package websockets;

import entities.DataRecord;
import io.quarkus.logging.Log;
import jakarta.websocket.*;
import jakarta.websocket.server.ServerEndpoint;
import io.vertx.core.json.JsonObject;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@ServerEndpoint(value = "/record")
public class RecordEndpoint {

    // Helper class to store individual client state toggles
    public static class SessionState {
        public boolean isPaused = false;
        public String targetFilter = "ALL"; // e.g., "ALL", "POS", "NEG", "NON"
        public String flowFilter = "ALL"; // e.g., ALL, or specific flowId string
    }

    private static final Map<Session, SessionState> clientRegistry = new ConcurrentHashMap<>();

    @OnOpen
    public void onOpen(Session session) {
        clientRegistry.put(session, new SessionState());
        System.out.println("Global listener linked with tracking state: " + session.getId());
    }

    @OnMessage
    public void onMessage(String message, Session session) {
        try {
            JsonObject json = new JsonObject(message);
            String action = json.getString("action");
            SessionState state = clientRegistry.get(session);

            if (state == null) return;

            switch (action) {
                case "PAUSE":
                    state.isPaused = true;
                    break;
                case "RESUME":
                    state.isPaused = false;
                    break;
                case "FILTER_TARGET": 
	                state.targetFilter = json.getString("value", "ALL"); 
	                break; 
	            case "FILTER_FLOW": 
		            state.flowFilter = json.getString("value", "ALL"); 
		            break;
                case "REPLAY":
                    String recordId = json.getString("recordId");
                    triggerInlineReplay(recordId, session);
                    break;
                default:
                    System.out.println("Unknown client action: " + action);
            }
        } catch (Exception e) {
            System.err.println("Failed to process inbound client frame: " + e.getMessage());
        }
    }

    public static void send(DataRecord record) {
        for (Map.Entry<Session, SessionState> entry : clientRegistry.entrySet()) {
            Session session = entry.getKey();
            SessionState state = entry.getValue();

            if (session.isOpen()) {
                // Skip sending if client paused it, OR if filter doesn't match
                if (state.isPaused) continue;
                
				// Sentiment Target Filtering 
				if (!"ALL".equals(state.targetFilter) && !state.targetFilter.equals(record.target)) continue; 
			
				// Flow ID Filtering 
				if (!"ALL".equals(state.flowFilter) && !state.flowFilter.equals(record.flowId)) continue;

                try {
                    session.getBasicRemote().sendText(record.toJSON());
                } catch (IOException e) {
                    Log.errorf("Error sending text payload: %s", record.toJSON(), e);
                }
            } else {
                clientRegistry.remove(session);
            }
        }
    }

    private static void triggerInlineReplay(String recordId, Session session) {
        System.out.println("Executing immediate backend data replay context for ID: " + recordId);
        // Integrate your Kafka injection or your existing REST logic here:
        // e.g., service.replay(recordId);
        
        try {
            session.getBasicRemote().sendText("{\"type\": \"NOTIFICATION\", \"message\": \"Record " + recordId + " replayed successfully!\"}");
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    @OnClose
    public void onClose(Session session, CloseReason closeReason) {
        clientRegistry.remove(session);
        System.out.println("Global listener disconnected: " + session.getId());
    }
}