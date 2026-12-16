package ru.yandex.practicum.telemetry.aggregator.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ru.yandex.practicum.kafka.telemetry.deserializer.BaseAvroDeserializer;
import ru.yandex.practicum.kafka.telemetry.deserializer.SensorEventDeserializer;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.serializer.AvroSerializer;
import ru.yandex.practicum.telemetry.aggregator.config.KafkaTopics;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.util.ReflectionTestUtils.invokeMethod;

class AggregationStarterTest {
    private static final KafkaTopics TOPICS = new KafkaTopics("telemetry.sensors.v1", "telemetry.snapshots.v1");
    private static final TopicPartition PARTITION = new TopicPartition(TOPICS.sensors(), 0);

    @ParameterizedTest
    @ValueSource(longs = {0, -30})
    void restoresCommittedStateAndPublishesOnlyNewMeasurements(long timestampShift) {
        var starter = new AggregationStarter(null, null, TOPICS);
        Instant firstReadingTime = Instant.ofEpochSecond(10 + timestampShift);
        Instant snapshotTime = Instant.ofEpochSecond(25 + timestampShift);
        try (var serializer = new AvroSerializer();
             var deserializer = new SensorEventDeserializer();
             var consumer = new MockConsumer<String, SensorEventAvro>(OffsetResetStrategy.EARLIEST);
             var producer = new MockProducer<String, SensorsSnapshotAvro>(
                     false, new StringSerializer(), serializer::serialize)) {
            consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
            consumer.schedulePollTask(() -> {
                consumer.commitSync(Map.of(PARTITION, new OffsetAndMetadata(2)));
                consumer.rebalance(List.of(PARTITION));
                consumer.addRecord(reading(0, "hub-a", "one", firstReadingTime.getEpochSecond(), false, serializer, deserializer));
                consumer.addRecord(reading(1, "hub-b", "one", firstReadingTime.getEpochSecond(), true, serializer, deserializer));
                consumer.addRecord(reading(2, "hub-a", "one", 20 + timestampShift, false, serializer, deserializer));
                consumer.addRecord(reading(3, "hub-a", "one", 5 + timestampShift, true, serializer, deserializer));
                consumer.addRecord(reading(4, "hub-a", "two", snapshotTime.getEpochSecond(), true, serializer, deserializer));
            });
            consumer.schedulePollTask(() -> invokeMethod(starter, "stop"));

            invokeMethod(starter, "aggregate", consumer, producer);

            assertThat(consumer.committed(Set.of(PARTITION)).get(PARTITION).offset()).isEqualTo(5);
            assertThat(producer.history()).singleElement().satisfies(published -> {
                assertThat(published.topic()).isEqualTo(TOPICS.snapshots());
                assertThat(published.key()).isEqualTo("hub-a");
                Long expectedKafkaTimestamp = timestampShift < 0 ? null : snapshotTime.toEpochMilli();
                assertThat(published.timestamp()).isEqualTo(expectedKafkaTimestamp);
                try (var decoder = new BaseAvroDeserializer<SensorsSnapshotAvro>(SensorsSnapshotAvro.getClassSchema())) {
                    var snapshot = decoder.deserialize(published.topic(),
                            serializer.serialize(published.topic(), published.value()));
                    assertThat(snapshot.getHubId()).isEqualTo("hub-a");
                    assertThat(snapshot.getTimestamp()).isEqualTo(snapshotTime);
                    assertThat(snapshot.getSensorsState()).containsExactlyInAnyOrderEntriesOf(Map.of(
                            "one", new SensorStateAvro(firstReadingTime, new SwitchSensorAvro(false)),
                            "two", new SensorStateAvro(snapshotTime, new SwitchSensorAvro(true))));
                }
            });
        }
    }

    @Test
    void doesNotCommitOffsetsWhenPublishingFails() {
        var starter = new AggregationStarter(null, null, TOPICS);
        try (var serializer = new AvroSerializer();
             var deserializer = new SensorEventDeserializer();
             var consumer = new MockConsumer<String, SensorEventAvro>(OffsetResetStrategy.EARLIEST);
             var producer = new MockProducer<String, SensorsSnapshotAvro>(
                     false, new StringSerializer(), serializer::serialize) {
                 @Override
                 public void flush() {
                     errorNext(new KafkaException("Broker did not acknowledge the snapshot"));
                 }
             }) {
            consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
            consumer.schedulePollTask(() -> {
                consumer.commitSync(Map.of(PARTITION, new OffsetAndMetadata(0)));
                consumer.rebalance(List.of(PARTITION));
                consumer.addRecord(reading(0, "hub-a", "one", 10, true, serializer, deserializer));
            });

            assertThatThrownBy(() -> invokeMethod(starter, "aggregate", consumer, producer))
                    .isInstanceOf(KafkaException.class)
                    .hasMessage("Could not publish snapshot");
            assertThat(consumer.committed(Set.of(PARTITION)).get(PARTITION).offset()).isZero();
        }
    }

    private static ConsumerRecord<String, SensorEventAvro> reading(long offset, String hub, String sensor, long seconds,
                                                                  boolean state, AvroSerializer serializer,
                                                                  SensorEventDeserializer deserializer) {
        var event = new SensorEventAvro(sensor, hub, Instant.ofEpochSecond(seconds), new SwitchSensorAvro(state));
        var value = deserializer.deserialize(TOPICS.sensors(), serializer.serialize(TOPICS.sensors(), event));
        return new ConsumerRecord<>(TOPICS.sensors(), 0, offset, hub, value);
    }
}
