package ru.yandex.practicum.telemetry.collector;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import net.devh.boot.grpc.server.config.GrpcServerProperties;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.ClimateSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.LightSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.MotionSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SwitchSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.TemperatureSensorProto;
import ru.yandex.practicum.kafka.telemetry.serializer.AvroSerializer;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {"grpc.server.address=127.0.0.1", "grpc.server.port=0"})
@AutoConfigureMockMvc
class CollectorApplicationTest {

    private static final String TIMESTAMP = "2024-08-06T16:54:03.129Z";
    private static final long TIMESTAMP_MILLIS = Instant.parse(TIMESTAMP).toEpochMilli();
    private static final Timestamp PROTO_TIMESTAMP = Timestamp.newBuilder()
            .setSeconds(Instant.parse(TIMESTAMP).getEpochSecond())
            .setNanos(Instant.parse(TIMESTAMP).getNano())
            .build();
    private static final String SENSOR = """
            {"id":"sensor.1","hubId":"hub.1","timestamp":"%s",%s}
            """;
    private static final String HUB = """
            {"hubId":"hub.1","timestamp":"%s",%s}
            """;

    @Autowired
    private MockMvc mvc;

    @Autowired
    private ObjectMapper json;

    @Autowired
    private GrpcServerProperties grpcServer;

    @MockBean
    private KafkaTemplate<String, SpecificRecordBase> kafka;

    private ManagedChannel grpcChannel;

    @BeforeEach
    void acknowledgeKafkaWrites() {
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
    }

    @AfterEach
    void closeGrpcChannel() {
        if (grpcChannel != null) {
            grpcChannel.shutdownNow();
        }
    }

    @ParameterizedTest(name = "{2} is published as Avro")
    @MethodSource("supportedEvents")
    void publishesEveryEventSubtype(String endpoint, String body, String payloadType,
                                   String expectedPayloadJson) throws Exception {
        MvcResult request = postJson(endpoint, body);
        mvc.perform(asyncDispatch(request)).andExpect(status().isOk());

        ProducerRecord<String, SpecificRecordBase> published = publishedRecord();
        boolean sensor = endpoint.endsWith("sensors");
        assertThat(published.topic()).isEqualTo(sensor ? "telemetry.sensors.v1" : "telemetry.hubs.v1");
        assertThat(published.key()).isEqualTo("hub.1");
        assertThat(published.timestamp()).isEqualTo(TIMESTAMP_MILLIS);

        GenericRecord decoded = decode(published);
        assertThat(decoded.getSchema().getName()).isEqualTo(sensor ? "SensorEventAvro" : "HubEventAvro");
        assertThat(decoded.get(sensor ? "hubId" : "hub_id").toString()).isEqualTo("hub.1");
        assertThat(decoded.get("timestamp")).isEqualTo(TIMESTAMP_MILLIS);
        if (sensor) {
            assertThat(decoded.get("id").toString()).isEqualTo("sensor.1");
        }
        GenericRecord payload = (GenericRecord) decoded.get("payload");
        assertThat(payload.getSchema().getName()).isEqualTo(payloadType);
        Map<String, Object> expectedPayload = json.readValue(expectedPayloadJson, new TypeReference<>() { });
        assertThat(recordFields(payload)).containsAllEntriesOf(expectedPayload);
    }

    @Test
    void defaultsTimestampAndOptionalLightMeasurements() throws Exception {
        long before = Instant.now().toEpochMilli();
        MvcResult request = postJson("/events/sensors", """
                {"id":"sensor.1","hubId":"hub.1","type":"LIGHT_SENSOR_EVENT"}
                """);
        mvc.perform(asyncDispatch(request)).andExpect(status().isOk());
        long after = Instant.now().toEpochMilli();

        ProducerRecord<String, SpecificRecordBase> published = publishedRecord();
        GenericRecord event = decode(published);
        assertThat((Long) event.get("timestamp")).isBetween(before, after);
        assertThat(published.timestamp()).isEqualTo(event.get("timestamp"));
        assertThat(recordFields((GenericRecord) event.get("payload")))
                .containsEntry("link_quality", 0)
                .containsEntry("luminosity", 0);
    }

    @ParameterizedTest
    @MethodSource("invalidEvents")
    void rejectsInvalidEventsBeforePublishing(String endpoint, String body) throws Exception {
        mvc.perform(post(endpoint).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(kafka);
    }

    @ParameterizedTest(name = "Kafka acknowledgement succeeds: {0}")
    @ValueSource(booleans = {true, false})
    void respondsOnlyAfterKafkaCompletes(boolean success) throws Exception {
        CompletableFuture<SendResult<String, SpecificRecordBase>> acknowledgement = new CompletableFuture<>();
        when(kafka.send(any(ProducerRecord.class))).thenReturn(acknowledgement);

        MvcResult request = postJson("/events/sensors", SENSOR.formatted(TIMESTAMP,
                "\"type\":\"SWITCH_SENSOR_EVENT\",\"state\":true"));
        assertThat(acknowledgement).isNotDone();
        assertThatThrownBy(() -> request.getAsyncResult(0)).isInstanceOf(IllegalStateException.class);

        if (success) {
            acknowledgement.complete(null);
        } else {
            acknowledgement.completeExceptionally(new KafkaException("Broker unavailable"));
        }
        mvc.perform(asyncDispatch(request))
                .andExpect(success ? status().isOk() : status().isServiceUnavailable());
    }

    @Test
    void rejectsPublishingWhenKafkaSendThrowsBeforeReturningFuture() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenThrow(new KafkaException("Producer buffer exhausted"));

        mvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(SENSOR.formatted(TIMESTAMP,
                                "\"type\":\"SWITCH_SENSOR_EVENT\",\"state\":true")))
                .andExpect(status().isServiceUnavailable());
        assertThat(publishedRecord().topic()).isEqualTo("telemetry.sensors.v1");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void grpcSensorEventWaitsForKafkaAcknowledgement(boolean success) throws Exception {
        CompletableFuture<SendResult<String, SpecificRecordBase>> acknowledgement = new CompletableFuture<>();
        when(kafka.send(any(ProducerRecord.class))).thenReturn(acknowledgement);
        SensorEventProto event = SensorEventProto.newBuilder()
                .setId("sensor.1")
                .setHubId("hub.1")
                .setTimestamp(PROTO_TIMESTAMP)
                .setSwitchSensor(SwitchSensorProto.getDefaultInstance())
                .build();

        var response = CollectorControllerGrpc.newFutureStub(openGrpcChannel())
                .withDeadlineAfter(5, TimeUnit.SECONDS)
                .collectSensorEvent(event);
        verify(kafka, timeout(5000)).send(any(ProducerRecord.class));
        assertThat(response).isNotDone();

        if (success) {
            acknowledgement.complete(null);
            assertThat(response.get(5, TimeUnit.SECONDS)).isEqualTo(Empty.getDefaultInstance());
        } else {
            acknowledgement.completeExceptionally(new KafkaException("Broker unavailable"));
            assertThatThrownBy(() -> response.get(5, TimeUnit.SECONDS))
                    .cause()
                    .isInstanceOfSatisfying(StatusRuntimeException.class,
                            failure -> assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE));
        }

        ProducerRecord<String, SpecificRecordBase> published = publishedRecord();
        assertThat(published.topic()).isEqualTo("telemetry.sensors.v1");
        assertThat(published.key()).isEqualTo("hub.1");
        assertThat(published.timestamp()).isEqualTo(TIMESTAMP_MILLIS);
        GenericRecord decoded = decode(published);
        assertThat(decoded.get("id").toString()).isEqualTo("sensor.1");
        assertThat(recordFields((GenericRecord) decoded.get("payload"))).containsEntry("state", false);
    }

    @Test
    void grpcPreservesPreEpochEventTimestampInAvro() throws Exception {
        SensorEventProto event = SensorEventProto.newBuilder()
                .setId("sensor.1")
                .setHubId("hub.1")
                .setTimestamp(Timestamp.newBuilder().setSeconds(-1).setNanos(999_000_000))
                .setSwitchSensor(SwitchSensorProto.getDefaultInstance())
                .build();
        var client = CollectorControllerGrpc.newBlockingStub(openGrpcChannel()).withDeadlineAfter(5, TimeUnit.SECONDS);

        assertThat(client.collectSensorEvent(event)).isEqualTo(Empty.getDefaultInstance());

        ProducerRecord<String, SpecificRecordBase> published = publishedRecord();
        assertThat(published.timestamp()).isNull();
        assertThat(decode(published).get("timestamp")).isEqualTo(-1L);
    }

    @Test
    void grpcScenarioEventPreservesConditionAndActionValuePresence() throws Exception {
        ScenarioAddedEventProto scenario = ScenarioAddedEventProto.newBuilder()
                .setName("Evening lights")
                .addCondition(ScenarioConditionProto.newBuilder().setSensorId("motion.1").setBoolValue(false))
                .addCondition(ScenarioConditionProto.newBuilder().setSensorId("light.1")
                        .setType(ConditionTypeProto.LUMINOSITY).setIntValue(0))
                .addCondition(ScenarioConditionProto.newBuilder().setSensorId("switch.1")
                        .setType(ConditionTypeProto.SWITCH))
                .addAction(DeviceActionProto.newBuilder().setSensorId("lamp.1"))
                .addAction(DeviceActionProto.newBuilder().setSensorId("lamp.2")
                        .setType(ActionTypeProto.SET_VALUE).setValue(0))
                .build();
        HubEventProto event = HubEventProto.newBuilder()
                .setHubId("hub.1")
                .setTimestamp(Timestamp.getDefaultInstance())
                .setScenarioAdded(scenario)
                .build();

        assertThat(CollectorControllerGrpc.newBlockingStub(openGrpcChannel())
                .withDeadlineAfter(5, TimeUnit.SECONDS)
                .collectHubEvent(event)).isEqualTo(Empty.getDefaultInstance());

        ProducerRecord<String, SpecificRecordBase> published = publishedRecord();
        assertThat(published.topic()).isEqualTo("telemetry.hubs.v1");
        assertThat(published.key()).isEqualTo("hub.1");
        assertThat(published.timestamp()).isZero();
        GenericRecord decoded = decode(published);
        Map<String, Object> expected = json.readValue("""
                {"name":"Evening lights","conditions":[
                    {"id":"motion.1","type":"MOTION","operation":"EQUALS","value":false},
                    {"id":"light.1","type":"LUMINOSITY","operation":"EQUALS","value":0},
                    {"id":"switch.1","type":"SWITCH","operation":"EQUALS","value":null}
                ],"actions":[
                    {"sensor_id":"lamp.1","type":"ACTIVATE","value":null},
                    {"sensor_id":"lamp.2","type":"SET_VALUE","value":0}
                ]}
                """, new TypeReference<>() { });
        assertThat(recordFields((GenericRecord) decoded.get("payload"))).isEqualTo(expected);
    }

    @ParameterizedTest
    @MethodSource("grpcSensorPayloads")
    void grpcPublishesSensorMeasurements(SensorEventProto.Builder payload, String payloadType,
                                         Map<String, Object> expected) throws Exception {
        SensorEventProto event = payload.setId("sensor.1").setHubId("hub.1").setTimestamp(PROTO_TIMESTAMP).build();
        var client = CollectorControllerGrpc.newBlockingStub(openGrpcChannel()).withDeadlineAfter(5, TimeUnit.SECONDS);

        assertThat(client.collectSensorEvent(event)).isEqualTo(Empty.getDefaultInstance());

        GenericRecord decoded = decode(publishedRecord());
        GenericRecord avroPayload = (GenericRecord) decoded.get("payload");
        assertThat(avroPayload.getSchema().getName()).isEqualTo(payloadType);
        assertThat(recordFields(avroPayload)).isEqualTo(expected);
    }

    private static Stream<Arguments> grpcSensorPayloads() {
        return Stream.of(
                Arguments.of(SensorEventProto.newBuilder().setClimateSensor(ClimateSensorProto.newBuilder()
                                .setTemperatureC(-15).setHumidity(62).setCo2Level(950)),
                        "ClimateSensorAvro", Map.of("temperature_c", -15, "humidity", 62, "co2_level", 950)),
                Arguments.of(SensorEventProto.newBuilder().setLightSensor(LightSensorProto.newBuilder()
                                .setLinkQuality(35).setLuminosity(210)),
                        "LightSensorAvro", Map.of("link_quality", 35, "luminosity", 210)),
                Arguments.of(SensorEventProto.newBuilder().setMotionSensor(MotionSensorProto.newBuilder()
                                .setLinkQuality(55).setMotion(true).setVoltage(3200)),
                        "MotionSensorAvro", Map.of("link_quality", 55, "motion", true, "voltage", 3200)),
                Arguments.of(SensorEventProto.newBuilder().setTemperatureSensor(TemperatureSensorProto.newBuilder()
                                .setTemperatureC(20).setTemperatureF(68)),
                        "TemperatureSensorAvro", Map.of("temperature_c", 20, "temperature_f", 68)));
    }

    @Test
    void grpcRejectsAnUnknownDeviceTypeBeforePublishing() {
        HubEventProto event = HubEventProto.newBuilder()
                .setHubId("hub.1")
                .setDeviceAdded(DeviceAddedEventProto.newBuilder().setId("sensor.1").setTypeValue(99))
                .build();
        var client = CollectorControllerGrpc.newBlockingStub(openGrpcChannel()).withDeadlineAfter(5, TimeUnit.SECONDS);

        assertThatThrownBy(() -> client.collectHubEvent(event))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        failure -> assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
        verifyNoInteractions(kafka);
    }

    private ManagedChannel openGrpcChannel() {
        grpcChannel = ManagedChannelBuilder.forAddress("127.0.0.1", grpcServer.getPort()).usePlaintext().build();
        return grpcChannel;
    }

    private MvcResult postJson(String endpoint, String body) throws Exception {
        return mvc.perform(post(endpoint).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(request().asyncStarted())
                .andReturn();
    }

    @SuppressWarnings({"unchecked"})
    private ProducerRecord<String, SpecificRecordBase> publishedRecord() {
        ArgumentCaptor<ProducerRecord<String, SpecificRecordBase>> record = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(record.capture());
        return record.getValue();
    }

    private GenericRecord decode(ProducerRecord<String, SpecificRecordBase> record) throws Exception {
        try (AvroSerializer serializer = new AvroSerializer()) {
            byte[] encoded = serializer.serialize(record.topic(), record.value());
            assertThat(encoded).isNotEmpty();
            return new GenericDatumReader<GenericRecord>(record.value().getSchema())
                    .read(null, DecoderFactory.get().binaryDecoder(encoded, null));
        }
    }

    private static Map<String, Object> recordFields(GenericRecord record) {
        Map<String, Object> result = new LinkedHashMap<>();
        record.getSchema().getFields().forEach(field -> result.put(field.name(), normalize(record.get(field.name()))));
        return result;
    }

    private static Object normalize(Object value) {
        if (value instanceof GenericRecord record) {
            return recordFields(record);
        }
        if (value instanceof List<?> items) {
            return items.stream().map(CollectorApplicationTest::normalize).toList();
        }
        if (value instanceof Number || value instanceof Boolean || value == null) {
            return value;
        }
        return value.toString();
    }

    private static Stream<Arguments> supportedEvents() {
        return Stream.of(
                sensor("CLIMATE_SENSOR_EVENT", "\"temperatureC\":23,\"humidity\":55,\"co2Level\":450",
                        "ClimateSensorAvro", "{\"temperature_c\":23,\"humidity\":55,\"co2_level\":450}"),
                sensor("LIGHT_SENSOR_EVENT", "\"linkQuality\":75,\"luminosity\":59",
                        "LightSensorAvro", "{\"link_quality\":75,\"luminosity\":59}"),
                sensor("MOTION_SENSOR_EVENT", "\"linkQuality\":99,\"motion\":true,\"voltage\":3000",
                        "MotionSensorAvro", "{\"link_quality\":99,\"motion\":true,\"voltage\":3000}"),
                sensor("SWITCH_SENSOR_EVENT", "\"state\":false",
                        "SwitchSensorAvro", "{\"state\":false}"),
                sensor("TEMPERATURE_SENSOR_EVENT", "\"temperatureC\":23,\"temperatureF\":73",
                        "TemperatureSensorAvro", "{\"temperature_c\":23,\"temperature_f\":73}"),
                hub("DEVICE_ADDED", "\"id\":\"sensor.1\",\"deviceType\":\"MOTION_SENSOR\"",
                        "DeviceAddedEventAvro", "{\"id\":\"sensor.1\",\"type\":\"MOTION_SENSOR\"}"),
                hub("DEVICE_REMOVED", "\"id\":\"sensor.1\"",
                        "DeviceRemovedEventAvro", "{\"id\":\"sensor.1\"}"),
                hub("SCENARIO_ADDED", """
                        "name":"Evening lights",
                        "conditions":[
                            {"sensorId":"light.1","type":"LUMINOSITY","operation":"LOWER_THAN","value":50},
                            {"sensorId":"motion.1","type":"MOTION","operation":"EQUALS","value":true},
                            {"sensorId":"switch.1","type":"SWITCH","operation":"EQUALS"}
                        ],
                        "actions":[
                            {"sensorId":"lamp.1","type":"ACTIVATE"},
                            {"sensorId":"lamp.2","type":"SET_VALUE","value":42}
                        ]
                        """, "ScenarioAddedEventAvro", """
                        {"name":"Evening lights","conditions":[
                            {"id":"light.1","type":"LUMINOSITY","operation":"LOWER_THAN","value":50},
                            {"id":"motion.1","type":"MOTION","operation":"EQUALS","value":true},
                            {"id":"switch.1","type":"SWITCH","operation":"EQUALS","value":null}
                        ],"actions":[
                            {"sensor_id":"lamp.1","type":"ACTIVATE","value":null},
                            {"sensor_id":"lamp.2","type":"SET_VALUE","value":42}
                        ]}
                        """),
                hub("SCENARIO_REMOVED", "\"name\":\"Evening lights\"",
                        "ScenarioRemovedEventAvro", "{\"name\":\"Evening lights\"}")
        );
    }

    private static Arguments sensor(String type, String fields, String payloadType, String payload) {
        return Arguments.of("/events/sensors", SENSOR.formatted(TIMESTAMP, "\"type\":\"" + type + "\"," + fields),
                payloadType, payload);
    }

    private static Arguments hub(String type, String fields, String payloadType, String payload) {
        return Arguments.of("/events/hubs", HUB.formatted(TIMESTAMP, "\"type\":\"" + type + "\"," + fields),
                payloadType, payload);
    }

    private static Stream<Arguments> invalidEvents() {
        return Stream.of(
                Arguments.of("/events/sensors", """
                        {"id":"sensor.1","hubId":"hub.1","type":"UNKNOWN_EVENT"}
                        """),
                Arguments.of("/events/sensors", """
                        {"id":"sensor.1","hubId":"hub.1","state":true}
                        """),
                Arguments.of("/events/sensors", """
                        {"id":"sensor.1","hubId":"hub.1","type":"SWITCH_SENSOR_EVENT"}
                        """),
                Arguments.of("/events/hubs", """
                        {"hubId":" ","type":"DEVICE_REMOVED","id":"sensor.1"}
                        """),
                Arguments.of("/events/hubs", """
                        {"hubId":"hub.1","type":"SCENARIO_ADDED","name":"Evening lights",
                         "conditions":[],"actions":[]}
                        """)
        );
    }
}
