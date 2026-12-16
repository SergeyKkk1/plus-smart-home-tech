package ru.yandex.practicum.telemetry.analyzer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

@ConfigurationProperties("analyzer")
public record AnalyzerProperties(Kafka kafka, Duration actionTimeout) {
    public record Kafka(Stream hubEvents, Stream snapshots) {
        public Kafka {
            if (hubEvents.groupId().equals(snapshots.groupId())) {
                throw new IllegalArgumentException("Analyzer consumers require different group IDs");
            }
        }
    }

    public record Stream(String topic, String groupId, Map<String, String> properties) {
        public Stream {
            properties = properties == null ? Map.of() : Map.copyOf(properties);
        }
    }
}
