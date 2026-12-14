package ru.yandex.practicum.telemetry.analyzer.entity;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.MapKey;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

@Entity
@Table(name = "hub_snapshots")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@RequiredArgsConstructor
public class HubSnapshot {
    @Id
    @NonNull
    private String hubId;

    private Instant timestamp;

    @OneToMany(mappedBy = "snapshot", cascade = CascadeType.ALL, orphanRemoval = true)
    @MapKey(name = "sensorId")
    private Map<String, SensorReading> readings = new HashMap<>();

    public void update(Instant timestamp, Set<String> sensorIds) {
        this.timestamp = timestamp;
        readings.keySet().retainAll(sensorIds);
    }

    public void recordReading(String sensorId, Instant timestamp, byte[] avroData) {
        SensorReading reading = readings.computeIfAbsent(sensorId, id -> new SensorReading(this, id));
        reading.update(timestamp, avroData);
    }
}
