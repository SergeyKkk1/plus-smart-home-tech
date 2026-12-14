package ru.yandex.practicum.telemetry.aggregator.service;

import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class SnapshotAggregator {
    private final Map<String, Map<String, SensorStateAvro>> hubs = new HashMap<>();

    public Optional<SensorsSnapshotAvro> updateState(SensorEventAvro event) {
        Map<String, SensorStateAvro> sensors = hubs.computeIfAbsent(event.getHubId(), hub -> new HashMap<>());
        SensorStateAvro previous = sensors.get(event.getId());
        if (previous != null && (previous.getTimestamp().isAfter(event.getTimestamp())
                || previous.getData().equals(event.getPayload()))) {
            return Optional.empty();
        }

        sensors.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        return Optional.of(new SensorsSnapshotAvro(event.getHubId(), event.getTimestamp(), Map.copyOf(sensors)));
    }
}
