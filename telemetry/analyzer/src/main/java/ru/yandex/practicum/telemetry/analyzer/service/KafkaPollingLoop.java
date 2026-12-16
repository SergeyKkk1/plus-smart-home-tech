package ru.yandex.practicum.telemetry.analyzer.service;

import io.grpc.StatusRuntimeException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.Deserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerProperties;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaPollingLoop {
    private final KafkaProperties kafka;
    private final SslBundles sslBundles;

    public <T> void run(AnalyzerProperties.Stream stream, Class<? extends Deserializer<T>> deserializer,
                        BooleanSupplier stopRequested, Consumer<ConsumerRecord<String, T>> process) {
        if (stopRequested.getAsBoolean()) {
            return;
        }
        var config = kafka.buildConsumerProperties(sslBundles);
        config.putAll(stream.properties());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, stream.groupId());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, deserializer);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (var consumer = new KafkaConsumer<String, T>(config)) {
            consumer.subscribe(List.of(stream.topic()));
            while (!stopRequested.getAsBoolean()) {
                var records = consumer.poll(Duration.ofSeconds(1));
                try {
                    for (var partition : records.partitions()) {
                        for (var record : records.records(partition)) {
                            if (stopRequested.getAsBoolean()) {
                                return;
                            }
                            if (!process(record, process)) {
                                consumer.seek(partition, record.offset());
                                break;
                            }
                            consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
                        }
                    }
                } catch (CommitFailedException | RebalanceInProgressException | TimeoutException failure) {
                    log.warn("Rejoining consumer group {} after an offset commit failure", stream.groupId(), failure);
                    consumer.unsubscribe();
                    consumer.subscribe(List.of(stream.topic()));
                }
            }
        }
    }

    private <T> boolean process(ConsumerRecord<String, T> record, Consumer<ConsumerRecord<String, T>> handler) {
        try {
            handler.accept(record);
            return true;
        } catch (RuntimeException failure) {
            if (!retryable(failure)) {
                throw failure;
            }
            log.warn("Retrying Kafka record {}-{} at offset {}", record.topic(), record.partition(),
                    record.offset(), failure);
            try {
                Thread.sleep(Duration.ofMillis(500));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while retrying a Kafka record", interrupted);
            }
            return false;
        }
    }

    private boolean retryable(RuntimeException failure) {
        if (failure instanceof StatusRuntimeException rpcFailure) {
            return switch (rpcFailure.getStatus().getCode()) {
                case UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, ABORTED -> true;
                default -> false;
            };
        }
        return failure instanceof TransientDataAccessException || failure instanceof RecoverableDataAccessException;
    }
}
