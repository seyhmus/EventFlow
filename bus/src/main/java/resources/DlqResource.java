package resources;

import entities.DataRecord;
import entities.FailedRecord;
import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;

import cache.DlqCache;
import java.util.List;

@Path("/api/dlq")
public class DlqResource {

    @Inject
    DlqCache dlqCache;

    @Channel("source-out")
    Emitter<DataRecord> recordEmitter;

    @Channel("parking-lot-out")
    Emitter<FailedRecord> parkingLotEmitter;

    private static final int MAX_RETRY_LIMIT = 3;

    @GET
    public List<FailedRecord> getFailedRecords() {
        return dlqCache.getAllFailures();
    }

    @POST
    @Path("/replay/{id}")
    public Response replayRecord(@PathParam("id") String id) {
        FailedRecord failedRecord = dlqCache.get(id);

        if (failedRecord == null) {
            return Response.status(Response.Status.NOT_FOUND)
                    .entity("{\"error\":\"Record not found\"}").build();
        }

        failedRecord.retryCount++;

        if (failedRecord.retryCount > MAX_RETRY_LIMIT) {
            dlqCache.remove(id);
            parkingLotEmitter.send(failedRecord);

            return Response.status(Response.Status.NOT_ACCEPTABLE)
                    .entity("{\"status\":\"ABANDONED_POISON_PILL\", \"message\":\"Exceeded max retries.\"}")
                    .build();
        }

        // Tag operational context markers back onto the tracking references before
        // replay
        failedRecord.originalRecord.setSystemMetadata("LAST_FAILED_STEP", failedRecord.failedStep);
        failedRecord.originalRecord.setSystemMetadata("RETRY_COUNT", String.valueOf(failedRecord.retryCount));

        // Re-inject the data record back into your core pipeline processing sequence
        recordEmitter.send(failedRecord.originalRecord);
        dlqCache.remove(id);

        return Response.ok("{\"status\":\"REPLAY_DISPATCHED\", \"attempt\":" + failedRecord.retryCount + "}").build();
    }

    @DELETE
    @Path("/dismiss/{id}")
    public Response dismissRecord(@PathParam("id") String id) {
        if (dlqCache.get(id) == null) {
            return Response.status(Response.Status.NOT_FOUND)
                    .entity("{\"error\":\"Record not found\"}").build();
        }

        // Quietly drop it from memory caches without replaying it anywhere
        dlqCache.remove(id);
        return Response.ok("{\"status\":\"DISMISSED\"}").build();
    }

    @POST
    @Path("/dismiss/batch")
    public Response dismissBatch(String commaSeparatedIds) {
        if (commaSeparatedIds == null || commaSeparatedIds.isBlank()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"No IDs provided\"}").build();
        }

        String[] ids = commaSeparatedIds.split(",");
        int count = 0;

        for (String id : ids) {
            if (dlqCache.get(id.trim()) != null) {
                dlqCache.remove(id.trim());
                count++;
            }
        }

        return Response.ok("{\"status\":\"BATCH_DISMISSED\", \"count\":" + count + "}").build();
    }
}