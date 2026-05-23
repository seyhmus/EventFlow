package client;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

public class OllamaClient {

    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final String ollamaUrl;
    private final String modelName;

    public OllamaClient(String ollamaUrl, String modelName) {
        this.ollamaUrl = ollamaUrl;
        this.modelName = modelName;
        this.objectMapper = new ObjectMapper();
        
        // Build an isolated, high-performance HTTP client thread pool
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }

    public String generateText(String prompt) throws Exception {
        OllamaDto.Request requestPayload = new OllamaDto.Request(this.modelName, prompt);
        String requestJson = objectMapper.writeValueAsString(requestPayload);

        HttpRequest httpRequest = HttpRequest.newBuilder()
                .uri(URI.create(ollamaUrl + "/api/generate"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(requestJson))
                .timeout(Duration.ofSeconds(45)) // Deep inference can take time on consumer hardware
                .build();

        HttpResponse<String> httpResponse = httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());

        if (httpResponse.statusCode() != 200) {
            throw new RuntimeException("Ollama API returned an unhealthy status code: " + httpResponse.statusCode());
        }

        OllamaDto.Response responsePayload = objectMapper.readValue(httpResponse.body(), OllamaDto.Response.class);
        return responsePayload.response;
    }
}