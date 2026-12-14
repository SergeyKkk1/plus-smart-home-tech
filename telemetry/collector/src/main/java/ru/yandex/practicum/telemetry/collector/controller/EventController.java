package ru.yandex.practicum.telemetry.collector.controller;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import jakarta.validation.Validator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.server.service.GrpcService;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;
import ru.yandex.practicum.telemetry.collector.service.EventService;
import ru.yandex.practicum.telemetry.collector.service.ProtoEventMapper;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import java.util.stream.Collectors;

@Slf4j
@GrpcService
@RequiredArgsConstructor
public class EventController extends CollectorControllerGrpc.CollectorControllerImplBase {
    private final EventService eventService;
    private final ProtoEventMapper mapper;
    private final Validator validator;

    @Override
    public void collectSensorEvent(SensorEventProto request, StreamObserver<Empty> response) {
        respondAfterPublishing(() -> {
            SensorEvent event = mapper.map(request);
            validate(event);
            return eventService.collect(event);
        }, response);
    }

    @Override
    public void collectHubEvent(HubEventProto request, StreamObserver<Empty> response) {
        respondAfterPublishing(() -> {
            HubEvent event = mapper.map(request);
            validate(event);
            return eventService.collect(event);
        }, response);
    }

    private void validate(Object event) {
        var violations = validator.validate(event);
        if (!violations.isEmpty()) {
            String description = violations.stream()
                    .map(violation -> violation.getPropertyPath() + " " + violation.getMessage())
                    .sorted()
                    .collect(Collectors.joining(", "));
            throw new IllegalArgumentException(description);
        }
    }

    private void respondAfterPublishing(Supplier<CompletableFuture<Void>> publish, StreamObserver<Empty> response) {
        CompletableFuture<Void> publication;
        try {
            publication = publish.get();
        } catch (RuntimeException failure) {
            response.onError(toGrpcError(failure));
            return;
        }

        publication.whenComplete((ignored, failure) -> {
            if (failure != null) {
                response.onError(toGrpcError(failure));
                return;
            }
            response.onNext(Empty.getDefaultInstance());
            response.onCompleted();
        });
    }

    private StatusRuntimeException toGrpcError(Throwable failure) {
        if (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        if (failure instanceof IllegalArgumentException) {
            return Status.INVALID_ARGUMENT.withDescription(failure.getMessage()).asRuntimeException();
        }
        if (failure instanceof ResponseStatusException publishingFailure
                && HttpStatus.SERVICE_UNAVAILABLE.equals(publishingFailure.getStatusCode())) {
            return Status.UNAVAILABLE.withDescription(publishingFailure.getReason()).asRuntimeException();
        }
        log.error("Failed to collect gRPC event", failure);
        return Status.INTERNAL.withDescription("Event could not be collected").asRuntimeException();
    }
}
