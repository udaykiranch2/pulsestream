package dev.pulsestream.generator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.PrintStream;
import java.time.DateTimeException;
import java.time.Instant;

public final class EventGeneratorMain {
    private static final ObjectWriter JSON = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .writer();

    private EventGeneratorMain() {}

    public static void main(String[] args) throws JsonProcessingException {
        int count;
        long seed;
        Instant start;
        try {
            if (args.length > 3) {
                throw new IllegalArgumentException("Expected at most three arguments");
            }
            count = args.length > 0 ? Integer.parseInt(args[0]) : 5;
            seed = args.length > 1 ? Long.parseLong(args[1]) : 42;
            start = args.length > 2 ? Instant.parse(args[2]) : EventGenerator.START;
            if (count < 0) {
                throw new IllegalArgumentException("Count must be nonnegative");
            }
        } catch (IllegalArgumentException | DateTimeException exception) {
            System.err.println(exception.getMessage());
            System.err.println("Usage: java -jar event-generator-0.1.0-SNAPSHOT.jar [count] [seed] [start-utc]");
            System.exit(2);
            return;
        }

        writeEvents(count, seed, start, System.out);
    }

    static void writeEvents(int count, long seed, PrintStream output) throws JsonProcessingException {
        writeEvents(count, seed, EventGenerator.START, output);
    }

    static void writeEvents(int count, long seed, Instant start, PrintStream output) throws JsonProcessingException {
        var generator = new EventGenerator(seed, start);
        for (int index = 0; index < count; index++) {
            output.println(JSON.writeValueAsString(generator.nextEvent()));
        }
    }
}
