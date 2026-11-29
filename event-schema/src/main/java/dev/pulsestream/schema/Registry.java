package dev.pulsestream.schema;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.avro.Schema;

public final class Registry {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String CONTENT_TYPE = "application/vnd.schemaregistry.v1+json";
    static final Map<Integer, Schema> CONTRACTS = Map.of(1, load(1), 2, load(2));

    private final String endpoint;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final Map<Integer, Schema> schemas = new ConcurrentHashMap<>();

    public Registry(String endpoint) {
        this.endpoint = endpoint.replaceFirst("/+$", "");
    }

    public Map<Integer, Integer> register(String subject) {
        request("PUT", "/config/" + subject, Map.of("compatibility", "BACKWARD_TRANSITIVE"));
        return Map.of(1, register(subject, 1), 2, register(subject, 2));
    }

    private int register(String subject, int version) {
        int id = request("POST", "/subjects/" + subject + "/versions",
                Map.of("schema", CONTRACTS.get(version).toString(), "schemaType", "AVRO")).path("id").asInt();
        if (id <= 0) {
            throw new IllegalStateException("Schema registry returned an invalid schema ID");
        }
        schemas.put(id, CONTRACTS.get(version));
        return id;
    }

    Schema schema(int id) {
        Schema schema = schemas.get(id);
        if (schema != null) {
            return schema;
        }
        JsonNode response = request("GET", "/schemas/ids/" + id, null);
        if (!response.path("schemaType").asText("AVRO").equals("AVRO")) {
            throw new InvalidWireEvent("Schema ID does not describe an Avro record");
        }
        Schema writer;
        try {
            writer = new Schema.Parser().parse(response.path("schema").asText());
        } catch (RuntimeException malformed) {
            throw new InvalidWireEvent("Registry returned a malformed Avro schema", malformed);
        }
        if (!CONTRACTS.containsValue(writer)) {
            throw new InvalidWireEvent("Unrecognized telemetry writer schema");
        }
        schemas.put(id, writer);
        return writer;
    }

    private JsonNode request(String method, String path, Map<String, String> data) {
        try {
            var body = data == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(data));
            var request = HttpRequest.newBuilder(URI.create(endpoint + path)).timeout(Duration.ofSeconds(8))
                    .header("Content-Type", CONTENT_TYPE).method(method, body).build();
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 404 && method.equals("GET")) {
                throw new InvalidWireEvent("Unknown schema ID");
            }
            if (response.statusCode() / 100 != 2) {
                throw new IllegalStateException("Schema registry returned HTTP " + response.statusCode());
            }
            return JSON.readTree(response.body());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Schema registry request interrupted", interrupted);
        } catch (IOException failure) {
            throw new IllegalStateException("Schema registry unavailable", failure);
        }
    }

    private static Schema load(int version) {
        try (InputStream input = Objects.requireNonNull(Registry.class.getResourceAsStream("/telemetry-v" + version + ".avsc"))) {
            return new Schema.Parser().parse(new String(input.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot read telemetry contract", failure);
        }
    }

    public static final class InvalidWireEvent extends IllegalArgumentException {
        public InvalidWireEvent(String message) {
            super(message);
        }

        public InvalidWireEvent(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
