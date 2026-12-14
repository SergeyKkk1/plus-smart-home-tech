package ru.yandex.practicum.telemetry.analyzer.entity;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;

import java.time.Instant;

@Entity
@Table(name = "pending_actions")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class PendingAction {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String topic;
    private int partitionId;
    private long snapshotOffset;
    private String hubId;
    private String scenarioName;
    private String sensorId;

    @Enumerated(EnumType.STRING)
    private ActionTypeAvro type;

    private Integer value;
    private Instant timestamp;

    public PendingAction(String topic, int partitionId, long snapshotOffset, String hubId, Instant timestamp,
                         ScenarioAction action) {
        this.topic = topic;
        this.partitionId = partitionId;
        this.snapshotOffset = snapshotOffset;
        this.hubId = hubId;
        this.timestamp = timestamp;
        this.scenarioName = action.getScenario().getName();
        this.sensorId = action.getSensor().getId();
        this.type = action.getAction().getType();
        this.value = action.getAction().getValue();
    }
}
