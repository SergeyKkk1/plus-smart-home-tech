package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.deserializer.HubEventDeserializer;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerProperties;

import java.util.function.BooleanSupplier;

@Component
@RequiredArgsConstructor
public class HubEventProcessor {
    private final AnalyzerProperties properties;
    private final KafkaPollingLoop polling;
    private final HubEventService service;

    public void run(BooleanSupplier stopRequested) {
        polling.run(properties.kafka().hubEvents(), HubEventDeserializer.class, stopRequested, record -> {
            if (record.value() != null) {
                service.apply(record.value());
            }
        });
    }
}
