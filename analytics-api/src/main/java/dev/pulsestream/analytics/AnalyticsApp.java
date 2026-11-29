package dev.pulsestream.analytics;

import dev.pulsestream.common.ClickHouse;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class AnalyticsApp {
    public static void main(String[] args) {
        SpringApplication.run(AnalyticsApp.class, args);
    }

    @Bean
    ClickHouse clickHouse() {
        return new ClickHouse();
    }

    @Bean
    HealthIndicator clickHouseHealth(ClickHouse database) {
        return () -> {
            try {
                database.execute("SELECT 1 FROM pulse.aggregate_rows LIMIT 0", Map.of());
                return Health.up().build();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return Health.down().build();
            } catch (java.io.IOException unavailable) {
                return Health.down().build();
            }
        };
    }
}
