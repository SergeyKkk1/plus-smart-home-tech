package ru.yandex.practicum.telemetry.collector.service;

import com.google.protobuf.Timestamp;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto.PayloadCase;
import ru.yandex.practicum.telemetry.collector.model.ActionType;
import ru.yandex.practicum.telemetry.collector.model.ConditionOperation;
import ru.yandex.practicum.telemetry.collector.model.ConditionType;
import ru.yandex.practicum.telemetry.collector.model.DeviceAction;
import ru.yandex.practicum.telemetry.collector.model.DeviceAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceRemovedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceType;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioCondition;
import ru.yandex.practicum.telemetry.collector.model.ScenarioRemovedEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;

import java.time.Instant;
import java.util.Map;
import java.util.function.Function;

@Component
public class ProtoEventMapper {
    private static final long MIN_TIMESTAMP_SECONDS = -62_135_596_800L;
    private static final long MAX_TIMESTAMP_SECONDS = 253_402_300_799L;

    private final Map<PayloadCase, Function<SensorEventProto, SensorEvent>> sensorMappers;

    public ProtoEventMapper(SensorPayloadMapper payloads) {
        sensorMappers = Map.of(
                PayloadCase.CLIMATE_SENSOR, request -> payloads.map(request.getClimateSensor()),
                PayloadCase.LIGHT_SENSOR, request -> payloads.map(request.getLightSensor()),
                PayloadCase.MOTION_SENSOR, request -> payloads.map(request.getMotionSensor()),
                PayloadCase.SWITCH_SENSOR, request -> payloads.map(request.getSwitchSensor()),
                PayloadCase.TEMPERATURE_SENSOR, request -> payloads.map(request.getTemperatureSensor()));
    }

    public SensorEvent map(SensorEventProto request) {
        PayloadCase payloadCase = request.getPayloadCase();
        Function<SensorEventProto, SensorEvent> mapPayload = sensorMappers.get(payloadCase);
        if (mapPayload == null) {
            throw new IllegalArgumentException("No handler for sensor payload " + payloadCase);
        }

        SensorEvent event = mapPayload.apply(request);
        event.setId(request.getId());
        event.setHubId(request.getHubId());
        if (request.hasTimestamp()) {
            event.setTimestamp(mapTimestamp(request.getTimestamp()));
        }
        return event;
    }

    public HubEvent map(HubEventProto request) {
        HubEvent event = switch (request.getPayloadCase()) {
            case DEVICE_ADDED -> map(request.getDeviceAdded());
            case DEVICE_REMOVED -> map(request.getDeviceRemoved());
            case SCENARIO_ADDED -> map(request.getScenarioAdded());
            case SCENARIO_REMOVED -> map(request.getScenarioRemoved());
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Hub event payload is required");
        };
        event.setHubId(request.getHubId());
        if (request.hasTimestamp()) {
            event.setTimestamp(mapTimestamp(request.getTimestamp()));
        }
        return event;
    }

    private DeviceAddedEvent map(DeviceAddedEventProto payload) {
        DeviceAddedEvent event = new DeviceAddedEvent();
        event.setId(payload.getId());
        event.setDeviceType(mapEnum(DeviceType.class, payload.getType()));
        return event;
    }

    private DeviceRemovedEvent map(DeviceRemovedEventProto payload) {
        DeviceRemovedEvent event = new DeviceRemovedEvent();
        event.setId(payload.getId());
        return event;
    }

    private ScenarioAddedEvent map(ScenarioAddedEventProto payload) {
        ScenarioAddedEvent event = new ScenarioAddedEvent();
        event.setName(payload.getName());
        event.setConditions(payload.getConditionList().stream().map(this::map).toList());
        event.setActions(payload.getActionList().stream().map(this::map).toList());
        return event;
    }

    private ScenarioRemovedEvent map(ScenarioRemovedEventProto payload) {
        ScenarioRemovedEvent event = new ScenarioRemovedEvent();
        event.setName(payload.getName());
        return event;
    }

    private ScenarioCondition map(ScenarioConditionProto payload) {
        ScenarioCondition condition = new ScenarioCondition();
        condition.setSensorId(payload.getSensorId());
        condition.setType(mapEnum(ConditionType.class, payload.getType()));
        condition.setOperation(mapEnum(ConditionOperation.class, payload.getOperation()));
        condition.setValue(switch (payload.getValueCase()) {
            case BOOL_VALUE -> payload.getBoolValue();
            case INT_VALUE -> payload.getIntValue();
            case VALUE_NOT_SET -> null;
        });
        return condition;
    }

    private DeviceAction map(DeviceActionProto payload) {
        DeviceAction action = new DeviceAction();
        action.setSensorId(payload.getSensorId());
        action.setType(mapEnum(ActionType.class, payload.getType()));
        if (payload.hasValue()) {
            action.setValue(payload.getValue());
        }
        return action;
    }

    private <T extends Enum<T>> T mapEnum(Class<T> type, Enum<?> value) {
        if (value.name().equals("UNRECOGNIZED")) {
            throw new IllegalArgumentException("Unrecognized " + type.getSimpleName());
        }
        return Enum.valueOf(type, value.name());
    }

    private Instant mapTimestamp(Timestamp timestamp) {
        long seconds = timestamp.getSeconds();
        int nanos = timestamp.getNanos();
        if (seconds < MIN_TIMESTAMP_SECONDS || seconds > MAX_TIMESTAMP_SECONDS || nanos < 0 || nanos >= 1_000_000_000) {
            throw new IllegalArgumentException("Invalid event timestamp");
        }
        return Instant.ofEpochSecond(seconds, nanos);
    }
}
