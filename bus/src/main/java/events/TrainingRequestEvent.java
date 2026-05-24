package events;

import java.io.Serializable;

public record TrainingRequestEvent(
        String jobId,
        String modelName) implements Serializable {
}