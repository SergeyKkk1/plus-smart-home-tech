package ru.yandex.practicum.telemetry.analyzer.entity;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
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

    @Entity(name = "SensorReading")
    @Table(name = "sensor_readings")
    @Getter
    @NoArgsConstructor(access = AccessLevel.PROTECTED)
    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    public static class SensorReading {
        @Id
        @GeneratedValue(strategy = GenerationType.IDENTITY)
        private Long id;

        @ManyToOne(fetch = FetchType.LAZY, optional = false)
        @JoinColumn(name = "hub_id", updatable = false)
        @NonNull
        private HubSnapshot snapshot;

        @NonNull
        private String sensorId;
        private Instant timestamp;
        private byte[] data;

        private void update(Instant timestamp, byte[] data) {
            this.timestamp = timestamp;
            this.data = data;
        }
    }
}
