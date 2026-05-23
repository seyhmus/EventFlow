package entities;

public class FailedRecord extends Entity {
    public DataRecord originalRecord;
    public String errorMessage;
    public String failedStep; // matching Flink pipeline steps
    public int retryCount;

    public FailedRecord() { super(); }

    public FailedRecord(DataRecord originalRecord, String errorMessage, String failedStep) {
        super();
        this.id = originalRecord.id;
        this.originalRecord = originalRecord;
        this.errorMessage = errorMessage;
        this.failedStep = failedStep;
        this.retryCount = 0;
    }
}