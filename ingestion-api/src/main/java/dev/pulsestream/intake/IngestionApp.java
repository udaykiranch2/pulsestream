package dev.pulsestream.intake;

import dev.pulsestream.common.KafkaIO;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class IngestionApp {
    public static void main(String[] args) {
        SpringApplication.run(IngestionApp.class, args);
    }

    @Bean(destroyMethod = "close")
    KafkaProducer<String, byte[]> producer() {
        return KafkaIO.producer();
    }
}
