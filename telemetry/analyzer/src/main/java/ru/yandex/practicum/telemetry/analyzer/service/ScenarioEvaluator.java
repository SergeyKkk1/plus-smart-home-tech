package ru.yandex.practicum.telemetry.analyzer.service;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.entity.Condition;
import ru.yandex.practicum.telemetry.analyzer.entity.Scenario;
import ru.yandex.practicum.telemetry.analyzer.entity.ScenarioAction;
import ru.yandex.practicum.telemetry.analyzer.entity.ScenarioCondition;
import ru.yandex.practicum.telemetry.analyzer.entity.Sensor;

import java.util.List;
import java.util.stream.Stream;

@Component
public class ScenarioEvaluator {
    public Stream<ScenarioAction> actionsFor(SensorsSnapshotAvro snapshot, List<Scenario> scenarios) {
        return scenarios.stream()
                .filter(scenario -> !scenario.getConditions().isEmpty())
                .filter(scenario -> scenario.getConditions().stream().allMatch(link -> matches(link, snapshot)))
                .filter(scenario -> scenario.getActions().stream().allMatch(action -> action.getSensor().isActive()))
                .flatMap(scenario -> scenario.getActions().stream());
    }

    private boolean matches(ScenarioCondition link, SensorsSnapshotAvro snapshot) {
        Sensor sensor = link.getSensor();
        SensorStateAvro state = snapshot.getSensorsState().get(sensor.getId());
        return sensor.isActive() && matches(link.getCondition(), state);
    }

    private boolean matches(Condition condition, SensorStateAvro state) {
        Integer expected = condition.getValue();
        if (state == null || expected == null) {
            return false;
        }
        Integer actual = measurement(condition.getType(), state.getData());
        return actual != null && switch (condition.getOperation()) {
            case EQUALS -> actual.equals(expected);
            case GREATER_THAN -> actual > expected;
            case LOWER_THAN -> actual < expected;
        };
    }

    private Integer measurement(ConditionTypeAvro type, Object data) {
        return switch (type) {
            case MOTION -> data instanceof MotionSensorAvro sensor ? (sensor.getMotion() ? 1 : 0) : null;
            case SWITCH -> data instanceof SwitchSensorAvro sensor ? (sensor.getState() ? 1 : 0) : null;
            case LUMINOSITY -> data instanceof LightSensorAvro sensor ? sensor.getLuminosity() : null;
            case TEMPERATURE -> switch (data) {
                case TemperatureSensorAvro sensor -> sensor.getTemperatureC();
                case ClimateSensorAvro sensor -> sensor.getTemperatureC();
                case null, default -> null;
            };
            case CO2LEVEL -> data instanceof ClimateSensorAvro sensor ? sensor.getCo2Level() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro sensor ? sensor.getHumidity() : null;
        };
    }
}
