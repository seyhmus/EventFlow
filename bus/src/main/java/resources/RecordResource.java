package resources;

import cache.FlowStore;

import io.smallrye.common.annotation.Blocking;

import java.util.List;

import entities.DataRecord;
import io.smallrye.mutiny.Multi;
import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import service.JMSService;
import service.ScyllaService;

/**
 * REST Web Service
 * 
 * @author seyhmus
 */
@Path("api/record")
public class RecordResource {

    @Inject
    JMSService messageService;

    @Inject
    FlowStore flowStore;

    @Inject
    ScyllaService scyllaService;

    public RecordResource() {
    }

    @POST
    @Consumes(MediaType.APPLICATION_JSON)
    public Response queue(DataRecord record) {
        try {
            messageService.publish(record);
            return Response.ok().build();
        } catch (Exception e) {
            return Response.serverError().header("message", e.getMessage()).build();
        }
    }

    @GET
    @Path("/paged")
    @Produces(MediaType.APPLICATION_JSON)
    @Blocking
    public Response getPagedRecords(
            @QueryParam("flowId") String flowId,
            @QueryParam("startTime") Long startTime,
            @QueryParam("endTime") Long endTime,
            @QueryParam("pageSize") @DefaultValue("20") int pageSize,
            @QueryParam("pageState") String pageState) {

        service.ScyllaService.PagedResult result = scyllaService.getPagedRecords(
                flowId, startTime, endTime, pageSize, pageState);

        return Response.ok(result).build();
    }

    @GET
    @Produces("application/x-ndjson") // (Newline Delimited JSON)
    @Blocking
    public Multi<DataRecord> streamRecords(
            @QueryParam("flowId") String flowId,
            @QueryParam("startTime") Long startTime,
            @QueryParam("endTime") Long endTime) {

        long end = (endTime != null) ? endTime : System.currentTimeMillis();
        long start = (startTime != null) ? startTime : (end - 86_400_000L); // last 24 hours

        List<DataRecord> records;

        if (flowId != null && !flowId.trim().isEmpty()) {
            records = scyllaService.get(flowId, start, end);
        } else {
            records = scyllaService.get(start, end);
        }

        return Multi.createFrom().iterable(records);
    }

}
