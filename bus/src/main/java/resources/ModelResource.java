package resources;

import java.io.InputStream;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import org.jboss.resteasy.reactive.RestForm;
import org.jboss.resteasy.reactive.multipart.FileUpload;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;

import entities.JobStatus;
import entities.TrainingJob;

import events.TrainingRequestEvent;

import cache.ModelStore;
import cache.RedisStateRepository;

import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import model.ModelManifest;
import services.ModelValidator;
import services.ModelValidatorFactory;
import services.ZipArtifact;
import services.ZipParser;

class ModelMetadataUpdate {
    public String status; // ACTIVE veya STAGING
    public String language;
    public MetricsDTO metrics;

    public static class MetricsDTO {
        public String accuracy;
        public String precision;
        public String recall;
    }
}

@Path("/api/models")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class ModelResource {

    @Inject
    ModelStore modelStore;

    @Inject
    RedisStateRepository stateRepository;

    @Inject
    @Channel("model-training-requests")
    Emitter<TrainingRequestEvent> trainingRequestEmitter;

    @Inject
    ZipParser zipParser;

    @GET
    public List<Map<String, String>> list() throws Exception {
        return modelStore.listModelsWithMetadata();
    }

    @POST
    @Path("/upload")
    @Consumes(MediaType.MULTIPART_FORM_DATA)
    public Response upload(@RestForm("file") FileUpload file) {
        if (file == null)
            return Response.status(Response.Status.BAD_REQUEST).build();

        try {
            String modelName = file.fileName();

            ZipArtifact artifact = zipParser.parse(file.filePath());
            ModelManifest manifest = artifact.getManifest();

            ModelValidator modelValidator = ModelValidatorFactory.getValidator(manifest.type());
            modelValidator.validate(artifact);

            byte[] fileBytes = Files.readAllBytes(file.filePath());
            modelStore.putModelArtifact(modelName, fileBytes, manifest);

            return Response.ok().header("message", "Pretrained archive deployed and auto-parsed successfully").build();
        } catch (IllegalArgumentException e) {
            // Eğer zip içinde .onnx veya .model dosyası yoksa ZipParser bu hatayı fırlatır
            return Response.status(Response.Status.BAD_REQUEST).header("message", e.getMessage()).build();
        } catch (Exception e) {
            return Response.status(Response.Status.INTERNAL_SERVER_ERROR).header("message", e.getMessage()).build();
        }
    }

    @PUT
    @Path("/{name}")
    @Consumes(MediaType.APPLICATION_JSON)
    public Response updateModelMetadata(@PathParam("name") String modelName, ModelMetadataUpdate updateData) {
        if (updateData == null) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        }

        try {
            // S3 nesnesinin kullanıcı etiketlerini hazırlıyoruz
            java.util.Map<String, String> userMetadata = new java.util.HashMap<>();
            userMetadata.put("status", updateData.status); // ACTIVE veya STAGING etiketini de S3'e yazıyoruz
            userMetadata.put("language", updateData.language);
            userMetadata.put("prop-accuracy", updateData.metrics.accuracy);
            userMetadata.put("prop-precision", updateData.metrics.precision);
            userMetadata.put("prop-recall", updateData.metrics.recall);

            // MinIO/S3 üzerindeki objeyi kendi üzerine kopyalayarak etiketleri kalıcı
            // yapıyoruz
            modelStore.updateObjectMetadata(modelName, userMetadata);

            return Response.ok()
                    .header("message", "Model metadata updated directly on S3")
                    .build();

        } catch (Exception e) {
            return Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                    .header("message", "S3 update failed: " + e.getMessage())
                    .build();
        }
    }

    @PUT
    @Path("/{name}/deploy")
    public Response deploy(@PathParam("name") String name) throws Exception {
        modelStore.deploy(name);
        return Response.ok().build();
    }

    @DELETE
    @Path("/{name}")
    public void delete(@PathParam("name") String name) throws Exception {
        modelStore.purge(name);
    }

    @POST
    @Path("/train")
    @Consumes(MediaType.MULTIPART_FORM_DATA)
    public Response train(@RestForm("file") InputStream fileStream, @RestForm("modelName") String name) {
        try {

            TrainingJob job = new TrainingJob(name, JobStatus.PENDING);

            modelStore.putTemporaryTrainingArtifact(job.id, fileStream);

            stateRepository.save(job);

            trainingRequestEmitter.send(new TrainingRequestEvent(job.id, name));

            // 202 Accepted and hob id
            return Response.accepted(Map.of("jobId", job.id, "status", JobStatus.PENDING)).build();
        } catch (Exception e) {
            return Response.serverError().header("message", e.getMessage()).build();
        }
    }

    @GET
    @Path("/jobs/{jobId}")
    public Response getJobStatus(@PathParam("jobId") String jobId) {
        TrainingJob job = stateRepository.findById(jobId);
        if (job == null) {
            return Response.status(Response.Status.NOT_FOUND).build();
        }
        return Response.ok(job).build();
    }

}