package ru.yandex.practicum.telemetry.aggregator;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import ru.yandex.practicum.kafka.telemetry.deserializer.SensorEventDeserializer;
import ru.yandex.practicum.kafka.telemetry.serializer.AvroSerializer;
import ru.yandex.practicum.telemetry.aggregator.config.KafkaTopics;
import ru.yandex.practicum.telemetry.aggregator.service.AggregationStarter;

import static org.assertj.core.api.Assertions.assertThat;

class AggregatorTest {
    @Test
    void bindsKafkaSettingsAndCreatesTheAggregationService() {
        new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withUserConfiguration(Aggregator.class)
                .withPropertyValues("spring.kafka.consumer.group-id=test-aggregator")
                .run(context -> {
                    assertThat(context).hasSingleBean(AggregationStarter.class);
                    var kafka = context.getBean(KafkaProperties.class);
                    assertThat(kafka.getConsumer().getGroupId()).isEqualTo("test-aggregator");
                    assertThat(kafka.getConsumer().getValueDeserializer()).isEqualTo(SensorEventDeserializer.class);
                    assertThat(kafka.getProducer().getValueSerializer()).isEqualTo(AvroSerializer.class);
                    assertThat(context.getBean(KafkaTopics.class))
                            .isEqualTo(new KafkaTopics("telemetry.sensors.v1", "telemetry.snapshots.v1"));
                });
    }
}
