package util;

public class SerializationViews {
    // For internal Flink <-> Kafka <-> Quarkus orchestration traffic
    public interface ClusterInternal {}
    
    // For cold storage blobs, ScyllaDB records, or public UI/API representations
    public interface PublicStorage {}
    
}
