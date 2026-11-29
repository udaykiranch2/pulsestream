package dev.pulsestream.common;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class ClickHouse {
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final String endpoint;
    private final String user;
    private final String password;

    public ClickHouse() {
        this(Settings.get("PULSE_CLICKHOUSE", "http://localhost:8126"),
                Settings.get("PULSE_CLICKHOUSE_USER", "pulse"), Settings.get("PULSE_CLICKHOUSE_PASSWORD", ""));
    }

    public ClickHouse(String endpoint, String user, String password) {
        this.endpoint = endpoint;
        this.user = user;
        this.password = password;
    }

    public void insert(String table, List<String> rows) throws IOException, InterruptedException {
        if (!rows.isEmpty()) {
            execute("INSERT INTO pulse." + table + " FORMAT JSONEachRow\n" + String.join("\n", rows), Map.of());
        }
    }

    public List<JsonNode> query(String sql, Map<String, String> parameters) throws IOException, InterruptedException {
        String result = execute(sql + " FORMAT JSONEachRow", parameters);
        List<JsonNode> nodes = new ArrayList<>();
        for (String line : result.split("\n")) {
            if (!line.isBlank()) {
                nodes.add(Json.MAPPER.readTree(line));
            }
        }
        return nodes;
    }

    public String execute(String sql, Map<String, String> parameters) throws IOException, InterruptedException {
        StringBuilder url = new StringBuilder(endpoint.replaceFirst("/+$", ""))
                .append("/?wait_end_of_query=1&output_format_json_quote_64bit_integers=0&input_format_defaults_for_omitted_fields=1");
        parameters.forEach((name, value) -> url.append("&param_").append(name).append('=')
                .append(URLEncoder.encode(value, StandardCharsets.UTF_8)));
        var request = HttpRequest.newBuilder(URI.create(url.toString())).timeout(Duration.ofSeconds(20))
                .header("X-ClickHouse-User", user).header("X-ClickHouse-Key", password)
                .POST(HttpRequest.BodyPublishers.ofString(sql)).build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IOException("ClickHouse HTTP " + response.statusCode() + ": "
                    + response.body().lines().findFirst().orElse("empty response"));
        }
        return response.body();
    }
}
