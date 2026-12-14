package ru.yandex.practicum.telemetry.aggregator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import ru.yandex.practicum.telemetry.aggregator.config.KafkaTopics;
import ru.yandex.practicum.telemetry.aggregator.service.AggregationStarter;

@SpringBootApplication
@EnableConfigurationProperties(KafkaTopics.class)
public class Aggregator {
    public static void main(String[] args) {
        try (var context = SpringApplication.run(Aggregator.class, args)) {
            context.getBean(AggregationStarter.class).start();
        }
    }
}
