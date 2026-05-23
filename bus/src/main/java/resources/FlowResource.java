package resources;

import java.util.List;

import cache.FlowStore;
import entities.Flow;
import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.Response;

/**
 * REST Web Service
 *
 * @author seyhmus
 */
@Path("api/flows")
public class FlowResource {

    @Inject
    FlowStore store;

    @POST //201 Created
    public Response create(Flow flow) {
        store.update(flow);
        return Response.status(Response.Status.CREATED).entity(flow).build();
    }

    @PUT //200 OK
    public Flow update(Flow flow) {
        store.update(flow);
        return flow;
    }

    @GET
    public List<Flow> list() {
        return store.getAll();
    }

    @Path("status/{status}")
    @GET
    public List<Flow> listByStatus(@PathParam("status") String statusStr) {
        Flow.Status status = Flow.Status.valueOf(statusStr);
        return store.getByStatus(status);
    }

    @Path("{flowId}")
    @GET
    public Flow getflow(@PathParam("flowId") String flowId) {
        return store.get(flowId);
    }

    @Path("{flowId}/activate")
    @PUT
    public void setActive(@PathParam("flowId") String flowId) {
        Flow flow = store.get(flowId);
        flow.status = Flow.Status.ACTIVE;
        store.update(flow);
    }

    @Path("{flowId}/deactivate")
    @PUT
    public void setInactive(@PathParam("flowId") String flowId) {
        Flow flow = store.get(flowId);
        flow.status = Flow.Status.INACTIVE;
        store.update(flow);
    }

    @Path("{flowId}")
    @DELETE
    public void purge(@PathParam("flowId") String flowId) {
        store.delete(flowId);
    }
}
