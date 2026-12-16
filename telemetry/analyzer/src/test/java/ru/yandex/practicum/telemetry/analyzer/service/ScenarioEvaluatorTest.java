package ru.yandex.practicum.telemetry.analyzer.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.entity.Action;
import ru.yandex.practicum.telemetry.analyzer.entity.Condition;
import ru.yandex.practicum.telemetry.analyzer.entity.Hub;
import ru.yandex.practicum.telemetry.analyzer.entity.Scenario;
import ru.yandex.practicum.telemetry.analyzer.entity.ScenarioAction;
import ru.yandex.practicum.telemetry.analyzer.entity.Sensor;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro.ACTIVATE;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.EQUALS;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.GREATER_THAN;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.LOWER_THAN;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.CO2LEVEL;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.HUMIDITY;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.LUMINOSITY;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.MOTION;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.SWITCH;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.TEMPERATURE;

class ScenarioEvaluatorTest {
    private static final String SENSOR_ID = "sensor";
    private final ScenarioEvaluator evaluator = new ScenarioEvaluator();

    @ParameterizedTest
    @MethodSource("measurements")
    void evaluatesTheRequestedMeasurement(ConditionTypeAvro type, ConditionOperationAvro operation, int reference,
                                         Object data, boolean expected) {
        var state = new SensorStateAvro(Instant.EPOCH, data);
        assertThat(actionsFor(new Condition(type, operation, reference), Map.of(SENSOR_ID, state)))
                .hasSize(expected ? 1 : 0);
    }

    @Test
    void requiresBothAReadingAndAReferenceValue() {
        assertThat(actionsFor(new Condition(SWITCH, EQUALS, 0), Map.of())).isEmpty();
        var state = new SensorStateAvro(Instant.EPOCH, new SwitchSensorAvro(false));
        assertThat(actionsFor(new Condition(SWITCH, EQUALS, null), Map.of(SENSOR_ID, state))).isEmpty();
    }

    private Stream<ScenarioAction> actionsFor(Condition condition, Map<String, SensorStateAvro> states) {
        Sensor sensor = mock(Sensor.class);
        when(sensor.getId()).thenReturn(SENSOR_ID);
        when(sensor.isActive()).thenReturn(true);
        Scenario scenario = new Scenario(mock(Hub.class), "test scenario");
        scenario.addCondition(sensor, condition);
        scenario.addAction(sensor, new Action(ACTIVATE, null));
        var snapshot = new SensorsSnapshotAvro("hub", Instant.EPOCH, states);
        return evaluator.actionsFor(snapshot, List.of(scenario));
    }

    private static Stream<Arguments> measurements() {
        return Stream.of(
                Arguments.of(MOTION, EQUALS, 1, new MotionSensorAvro(22, true, 30), true),
                Arguments.of(SWITCH, EQUALS, 0, new SwitchSensorAvro(false), true),
                Arguments.of(LUMINOSITY, LOWER_THAN, 500, new LightSensorAvro(1, 500), false),
                Arguments.of(TEMPERATURE, LOWER_THAN, 15, new TemperatureSensorAvro(14, 57), true),
                Arguments.of(TEMPERATURE, LOWER_THAN, 15, new ClimateSensorAvro(14, 40, 1000), true),
                Arguments.of(CO2LEVEL, GREATER_THAN, 999, new ClimateSensorAvro(14, 40, 1000), true),
                Arguments.of(HUMIDITY, GREATER_THAN, 40, new ClimateSensorAvro(14, 40, 1000), false),
                Arguments.of(MOTION, EQUALS, 1, new SwitchSensorAvro(true), false));
    }
}
