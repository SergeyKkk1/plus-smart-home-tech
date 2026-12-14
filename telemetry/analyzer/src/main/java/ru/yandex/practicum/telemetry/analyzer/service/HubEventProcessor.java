package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.deserializer.HubEventDeserializer;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerProperties;

@Component
@RequiredArgsConstructor
public class HubEventProcessor implements Runnable {
    private final AnalyzerProperties properties;
    private final KafkaPollingLoop polling;
    private final HubEventService service;

    @Override
    public void run() {
        polling.run(properties.kafka().hubEvents(), HubEventDeserializer.class, record -> {
            if (record.value() != null) {
                service.apply(record.value());
            }
        });
    }
}
