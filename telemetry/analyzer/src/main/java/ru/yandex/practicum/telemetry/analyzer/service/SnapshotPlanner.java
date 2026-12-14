package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serializer.AvroSerializer;
import ru.yandex.practicum.telemetry.analyzer.entity.HubSnapshot;
import ru.yandex.practicum.telemetry.analyzer.entity.PendingAction;
import ru.yandex.practicum.telemetry.analyzer.repository.HubRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.HubSnapshotRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.PendingActionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SnapshotOffsetRepository;

@Service
@RequiredArgsConstructor
public class SnapshotPlanner {
    private final SnapshotOffsetRepository offsets;
    private final HubRepository hubs;
    private final HubSnapshotRepository snapshots;
    private final ScenarioRepository scenarios;
    private final PendingActionRepository pendingActions;
    private final ScenarioEvaluator evaluator;
    private final AvroSerializer serializer = new AvroSerializer();

    @Transactional
    public void plan(ConsumerRecord<String, SensorsSnapshotAvro> record) {
        if (!offsets.advance(record.topic(), record.partition(), record.offset()) || record.value() == null) {
            return;
        }

        SensorsSnapshotAvro snapshot = record.value();
        String hubId = snapshot.getHubId();
        hubs.ensureExists(hubId);
        hubs.lockById(hubId);

        HubSnapshot stored = snapshots.findById(hubId).orElseGet(() -> new HubSnapshot(hubId));
        stored.update(snapshot.getTimestamp(), snapshot.getSensorsState().keySet());
        snapshot.getSensorsState().forEach((sensorId, reading) -> {
            byte[] avroData = serializer.serialize(record.topic(), reading);
            stored.recordReading(sensorId, reading.getTimestamp(), avroData);
        });
        snapshots.save(stored);

        var actions = evaluator.actionsFor(snapshot, scenarios.findByHubIdOrderById(hubId))
                .map(action -> new PendingAction(record.topic(), record.partition(), record.offset(),
                        hubId, snapshot.getTimestamp(), action))
                .toList();
        pendingActions.saveAll(actions);
    }
}
