package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.entity.Action;
import ru.yandex.practicum.telemetry.analyzer.entity.Condition;
import ru.yandex.practicum.telemetry.analyzer.entity.Hub;
import ru.yandex.practicum.telemetry.analyzer.entity.Scenario;
import ru.yandex.practicum.telemetry.analyzer.entity.Sensor;
import ru.yandex.practicum.telemetry.analyzer.repository.HubRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;

import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventService {
    private final HubRepository hubs;
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;

    @Transactional
    public void apply(HubEventAvro event) {
        String hubId = event.getHubId();
        hubs.ensureExists(hubId);
        Hub hub = hubs.lockById(hubId);

        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> register(hubId, added);
            case DeviceRemovedEventAvro removed ->
                    sensors.findByIdAndHubId(removed.getId(), hubId).ifPresent(Sensor::deactivate);
            case ScenarioAddedEventAvro added -> saveScenario(hub, added);
            case ScenarioRemovedEventAvro removed ->
                    scenarios.findByHubIdAndName(hubId, removed.getName()).ifPresent(scenarios::delete);
            default -> throw new IllegalArgumentException("Unsupported hub event for " + hubId);
        }
    }

    private void register(String hubId, DeviceAddedEventAvro event) {
        if (sensors.register(event.getId(), hubId, event.getType().name()) == 0) {
            log.warn("Ignored registration of device {} for hub {} because it belongs to another hub",
                    event.getId(), hubId);
        }
    }

    private void saveScenario(Hub hub, ScenarioAddedEventAvro event) {
        var sensorIds = Stream.concat(event.getConditions().stream().map(ScenarioConditionAvro::getId),
                        event.getActions().stream().map(DeviceActionAvro::getSensorId))
                .collect(Collectors.toSet());
        var devices = sensors.findByIdInAndHubIdAndActiveTrue(sensorIds, hub.getId()).stream()
                .collect(Collectors.toMap(Sensor::getId, Function.identity()));
        if (devices.size() != sensorIds.size()) {
            log.warn("Ignored scenario {} for hub {} because it refers to an unregistered device",
                    event.getName(), hub.getId());
            return;
        }

        Scenario scenario = scenarios.findByHubIdAndName(hub.getId(), event.getName())
                .orElseGet(() -> new Scenario(hub, event.getName()));
        scenario.clearRules();
        event.getConditions().forEach(rule -> {
            Sensor sensor = devices.get(rule.getId());
            Integer value = numericValue(rule.getValue());
            Condition condition = new Condition(rule.getType(), rule.getOperation(), value);
            scenario.addCondition(sensor, condition);
        });
        event.getActions().forEach(rule -> {
            Sensor sensor = devices.get(rule.getSensorId());
            Action action = new Action(rule.getType(), (Integer) rule.getValue());
            scenario.addAction(sensor, action);
        });
        scenarios.save(scenario);
    }

    private Integer numericValue(Object value) {
        return switch (value) {
            case null -> null;
            case Integer number -> number;
            case Boolean flag -> flag ? 1 : 0;
            default -> throw new IllegalArgumentException("Unsupported condition value " + value);
        };
    }
}
