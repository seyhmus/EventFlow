package entities;

import java.util.Map;

public class TrainingJob extends Entity {
    public String modelName;
    public JobStatus status;
    public String error;
    public Map<String, String> metrics;

    public TrainingJob() {
    }

    public TrainingJob(String modelName, JobStatus status) {
        super();
        this.modelName = modelName;
        this.status = status;
    }

}