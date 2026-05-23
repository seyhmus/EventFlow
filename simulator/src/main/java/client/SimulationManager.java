package client;

import java.util.Random;

public class SimulationManager {

    private final OllamaClient ollamaClient;
    private final Random random = new Random();

    private final String[] operators = { "Turkcell", "Türk Telekom", "Vodafone", "Superonline" };

    private final String[] negativeContexts = {
            "is experiencing a massive fiber infrastructure outage or high ping in online games",
            "is charging exorbitant prices for contract renewals (taahhüt yenileme fiyatları uçmuş)",
            "customer service (müşteri hizmetleri) has been holding on the line for 30 minutes without answering"
    };

    private final String[] neutralContexts = {
            "is asking about how to transfer their home internet subscription to a new address (nakil işlemleri)",
            "wants to know if there is a coverage map available for rural/sub-urban areas",
            "received their monthly invoice and is verifying the standard tax breakdown fees"
    };

    private final String[] positiveContexts = {
            "is praising the incredible 5G gigabit speeds and low-latency mobile connectivity",
            "experienced very fast issue resolution from the technical support field team today",
            "is highly satisfied with the stable fiber connection during working from home hours"
    };

    public SimulationManager(OllamaClient ollamaClient) {
        this.ollamaClient = ollamaClient;
    }

    public String buildNextPrompt() {
        String targetOperator = operators[random.nextInt(operators.length)];

        // Randomly pick a sentiment track: 0 = Negative, 1 = Neutral, 2 = Positive
        int track = random.nextInt(3);
        String targetContext;
        String expectedIntent;

        if (track == 0) {
            targetContext = negativeContexts[random.nextInt(negativeContexts.length)];
            expectedIntent = "CRITIQUE_OR_BILLING";
        } else if (track == 1) {
            targetContext = neutralContexts[random.nextInt(neutralContexts.length)];
            expectedIntent = "INQUIRY_OR_INFO";
        } else {
            targetContext = positiveContexts[random.nextInt(positiveContexts.length)];
            expectedIntent = "PRAISE_OR_SATISFACTION";
        }

        return "You are an advanced simulation engine for an event-driven big data project named EventFlow. " +
                "Generate exactly one realistic Turkish user comment about the operator '" + targetOperator + "'. " +
                "Context context of the comment: The user " + targetContext + ". " +
                "CRITICAL: Output ONLY a valid JSON object matching this schema exactly: " +
                "{\"author\": \"a random Turkish username like @can_kaya or emre92\", " +
                "\"text\": \"the actual comment in realistic Turkish incorporating slang/typos if negative, or formal phrasing if neutral\", "
                +
                "\"intent\": \"" + expectedIntent + "\"}. " +
                "Do not output markdown code blocks (```json) or any metadata text outside the brackets.";
    }

    public String fetchSimulatedPayload() throws Exception {
        String prompt = buildNextPrompt();
        return ollamaClient.generateText(prompt);
    }
}