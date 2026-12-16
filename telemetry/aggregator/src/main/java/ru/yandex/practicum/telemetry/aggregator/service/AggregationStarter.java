package ru.yandex.practicum.telemetry.aggregator.service;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.aggregator.config.KafkaTopics;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

@Component
@RequiredArgsConstructor
public class AggregationStarter {
    private final KafkaProperties kafka;
    private final SslBundles sslBundles;
    private final KafkaTopics topics;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile boolean stopping;
    private volatile Consumer<String, SensorEventAvro> activeConsumer;

    public void start() {
        var consumerProperties = kafka.buildConsumerProperties(sslBundles);
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (var consumer = new KafkaConsumer<String, SensorEventAvro>(consumerProperties);
             var producer = new KafkaProducer<String, SensorsSnapshotAvro>(kafka.buildProducerProperties(sslBundles))) {
            activeConsumer = consumer;
            aggregate(consumer, producer);
        } finally {
            activeConsumer = null;
            stopped.countDown();
        }
    }

    private void aggregate(Consumer<String, SensorEventAvro> consumer, Producer<String, SensorsSnapshotAvro> producer) {
        Map<TopicPartition, PartitionSnapshots> partitions = new HashMap<>();
        subscribe(consumer, partitions);

        try {
            while (!stopping) {
                var records = consumer.poll(Duration.ofSeconds(1));
                if (!records.isEmpty()) {
                    processBatch(consumer, producer, records, partitions);
                }
            }
        } catch (WakeupException exception) {
            if (!stopping) {
                throw exception;
            }
        }
    }

    private void subscribe(Consumer<String, SensorEventAvro> consumer,
                           Map<TopicPartition, PartitionSnapshots> partitions) {
        consumer.subscribe(List.of(topics.sensors()), new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
                revoked.forEach(partitions::remove);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> assigned) {
                var added = new HashSet<>(assigned);
                added.removeAll(partitions.keySet());
                if (added.isEmpty()) {
                    return;
                }
                var committed = consumer.committed(added);
                var replay = new HashSet<TopicPartition>();
                for (TopicPartition partition : added) {
                    OffsetAndMetadata offset = committed.get(partition);
                    long firstNewOffset = 0;
                    if (offset != null) {
                        firstNewOffset = offset.offset();
                        replay.add(partition);
                    }
                    partitions.put(partition, new PartitionSnapshots(new SnapshotAggregator(), firstNewOffset));
                }
                if (!replay.isEmpty()) {
                    consumer.seekToBeginning(replay);
                }
            }
        });
    }

    private void processBatch(Consumer<String, SensorEventAvro> consumer, Producer<String, SensorsSnapshotAvro> producer,
                              ConsumerRecords<String, SensorEventAvro> records,
                              Map<TopicPartition, PartitionSnapshots> partitions) {
        var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
        var publications = new ArrayList<Future<RecordMetadata>>();

        for (TopicPartition partition : records.partitions()) {
            PartitionSnapshots snapshots = partitions.get(partition);
            for (var record : records.records(partition)) {
                boolean live = record.offset() >= snapshots.firstNewOffset();
                if (record.value() != null) {
                    var update = snapshots.aggregator().updateState(record.value());
                    if (live && update.isPresent()) {
                        SensorsSnapshotAvro snapshot = update.get();
                        long snapshotTimestamp = snapshot.getTimestamp().toEpochMilli();
                        Long kafkaTimestamp = snapshotTimestamp >= 0 ? snapshotTimestamp : null;
                        var publication = new ProducerRecord<>(topics.snapshots(), null, kafkaTimestamp,
                                snapshot.getHubId(), snapshot);
                        publications.add(producer.send(publication));
                    }
                }
                if (live) {
                    offsets.put(partition, new OffsetAndMetadata(record.offset() + 1));
                }
            }
        }

        if (!publications.isEmpty()) {
            producer.flush();
            awaitPublications(publications);
        }
        if (!offsets.isEmpty()) {
            commit(consumer, offsets);
        }
    }

    private void awaitPublications(List<Future<RecordMetadata>> publications) {
        try {
            for (Future<RecordMetadata> publication : publications) {
                publication.get();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new KafkaException("Interrupted while publishing snapshots", exception);
        } catch (ExecutionException exception) {
            throw new KafkaException("Could not publish snapshot", exception.getCause());
        }
    }

    private void commit(Consumer<String, SensorEventAvro> consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
        try {
            consumer.commitSync(offsets);
        } catch (WakeupException exception) {
            if (!stopping) {
                throw exception;
            }
            consumer.commitSync(offsets);
        }
    }

    @PreDestroy
    private void stop() {
        stopping = true;
        var consumer = activeConsumer;
        if (consumer != null) {
            consumer.wakeup();
            try {
                stopped.await();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private record PartitionSnapshots(SnapshotAggregator aggregator, long firstNewOffset) {
    }
}
