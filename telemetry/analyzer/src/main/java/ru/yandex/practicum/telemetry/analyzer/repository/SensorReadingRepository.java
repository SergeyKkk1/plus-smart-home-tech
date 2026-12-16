package ru.yandex.practicum.telemetry.analyzer.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.yandex.practicum.telemetry.analyzer.entity.HubSnapshot.SensorReading;

public interface SensorReadingRepository extends JpaRepository<SensorReading, Long> {
}
