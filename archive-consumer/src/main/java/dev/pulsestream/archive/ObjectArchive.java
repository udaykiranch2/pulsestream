package dev.pulsestream.archive;

import dev.pulsestream.common.Json;
import dev.pulsestream.common.Settings;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

final class ObjectArchive implements AutoCloseable {
    private final String bucket = Settings.get("PULSE_S3_BUCKET", "pulsestream");
    private final S3Client s3 = S3Client.builder().region(Region.US_EAST_1)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                    Settings.get("PULSE_S3_ACCESS_KEY", ""), Settings.get("PULSE_S3_SECRET_KEY", ""))))
            .endpointOverride(URI.create(Settings.get("PULSE_S3_URL", "http://localhost:9004")))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
            .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(35)))
            .build();

    void write(int partition, List<ConsumerRecord<String, byte[]>> records) throws IOException {
        long first = records.getFirst().offset();
        long last = records.getLast().offset();
        String path = partitionPath(partition) + String.format(Locale.ROOT, "%020d-%020d", first, last);
        String object = "raw/" + path + ".ndjson.gz";
        var gzip = new ByteArrayOutputStream();
        try (var out = new GZIPOutputStream(gzip)) {
            for (var record : records) {
                var line = new ArchivedRecord(record.offset(), record.key(), record.value());
                out.write((Json.write(line) + "\n").getBytes(StandardCharsets.UTF_8));
            }
        }
        byte[] data = gzip.toByteArray();
        put(object, "application/gzip", data);
        var manifest = new Manifest(partition, first, last, records.size(), object, checksum(data), 1);
        put("manifests/" + path + ".json", "application/json", Json.write(manifest).getBytes(StandardCharsets.UTF_8));
    }

    Iterable<String> manifests(int partition) {
        var request = ListObjectsV2Request.builder().bucket(bucket).prefix("manifests/" + partitionPath(partition)).build();
        return () -> s3.listObjectsV2Paginator(request).contents().stream().map(object -> object.key()).iterator();
    }

    Manifest readManifest(String key) throws IOException {
        try (var data = s3.getObject(request -> request.bucket(bucket).key(key))) {
            return Json.MAPPER.readValue(data, Manifest.class);
        }
    }

    void readRecords(Manifest manifest, RecordReader reader) throws Exception {
        byte[] data = s3.getObjectAsBytes(request -> request.bucket(bucket).key(manifest.object())).asByteArray();
        if (!checksum(data).equals(manifest.sha256())) {
            throw new IOException("Archive checksum mismatch for " + manifest.object());
        }
        try (var input = new BufferedReader(new InputStreamReader(
                new GZIPInputStream(new java.io.ByteArrayInputStream(data)), StandardCharsets.UTF_8))) {
            long previous = -1;
            int count = 0;
            for (String line = input.readLine(); line != null; line = input.readLine()) {
                var record = Json.MAPPER.readValue(line, ArchivedRecord.class);
                if ((count == 0 && record.offset() != manifest.firstOffset()) || record.offset() <= previous
                        || record.offset() > manifest.lastOffset()) {
                    throw new IOException("Archive offsets do not match the manifest");
                }
                count++;
                previous = record.offset();
                reader.read(record);
            }
            if (count != manifest.count() || previous != manifest.lastOffset()) {
                throw new IOException("Archive record count or last offset does not match the manifest");
            }
        }
    }

    private void put(String key, String type, byte[] body) {
        // A repeated fetch of the same offset range overwrites it with identical data.
        s3.putObject(PutObjectRequest.builder().bucket(bucket).key(key).contentType(type).build(), RequestBody.fromBytes(body));
    }

    private static String partitionPath(int partition) {
        return String.format(Locale.ROOT, "partition=%05d/", partition);
    }

    private static String checksum(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    @Override
    public void close() {
        s3.close();
    }

    record Manifest(int partition, long firstOffset, long lastOffset, int count, String object, String sha256, int version) {}

    record ArchivedRecord(long offset, String key, byte[] value) {}

    @FunctionalInterface
    interface RecordReader {
        void read(ArchivedRecord record) throws Exception;
    }
}
