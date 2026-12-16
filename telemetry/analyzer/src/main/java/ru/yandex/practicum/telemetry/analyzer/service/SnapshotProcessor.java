package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.deserializer.SensorsSnapshotDeserializer;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerProperties;

import java.util.function.BooleanSupplier;

@Component
@RequiredArgsConstructor
public class SnapshotProcessor {
    private final AnalyzerProperties properties;
    private final KafkaPollingLoop polling;
    private final SnapshotPlanner planner;
    private final ActionDispatcher dispatcher;

    public void start(BooleanSupplier stopRequested) {
        polling.run(properties.kafka().snapshots(), SensorsSnapshotDeserializer.class, stopRequested, record -> {
            planner.plan(record);
            dispatcher.sendBatch(record.topic(), record.partition(), record.offset());
        });
    }
}
