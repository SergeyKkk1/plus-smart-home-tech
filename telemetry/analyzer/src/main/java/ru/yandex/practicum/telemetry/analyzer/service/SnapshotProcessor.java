package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.deserializer.SensorsSnapshotDeserializer;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerProperties;
import ru.yandex.practicum.telemetry.analyzer.repository.PendingActionRepository;

@Component
@RequiredArgsConstructor
public class SnapshotProcessor {
    private final AnalyzerProperties properties;
    private final KafkaPollingLoop polling;
    private final SnapshotPlanner planner;
    private final PendingActionRepository actions;
    private final ActionDispatcher dispatcher;

    public void start() {
        polling.run(properties.kafka().snapshots(), SensorsSnapshotDeserializer.class, record -> {
            planner.plan(record);
            actions.findPendingIds(record.topic(), record.partition(), record.offset())
                    .forEach(dispatcher::send);
        });
    }
}
