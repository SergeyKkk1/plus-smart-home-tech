package ru.yandex.practicum.telemetry.analyzer.service;

import com.google.protobuf.Timestamp;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerProperties;
import ru.yandex.practicum.telemetry.analyzer.entity.PendingAction;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Service
public class HubRouterClient {
    private final HubRouterControllerBlockingStub client;
    private final Duration timeout;

    public HubRouterClient(@GrpcClient("hub-router") HubRouterControllerBlockingStub client,
                           AnalyzerProperties properties) {
        this.client = client;
        this.timeout = properties.actionTimeout();
    }

    public void execute(PendingAction action) {
        var command = DeviceActionProto.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            command.setValue(action.getValue());
        }
        var timestamp = Timestamp.newBuilder()
                .setSeconds(action.getTimestamp().getEpochSecond())
                .setNanos(action.getTimestamp().getNano());
        var request = DeviceActionRequest.newBuilder()
                .setHubId(action.getHubId())
                .setScenarioName(action.getScenarioName())
                .setAction(command)
                .setTimestamp(timestamp)
                .build();
        client.withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS).handleDeviceAction(request);
    }
}
