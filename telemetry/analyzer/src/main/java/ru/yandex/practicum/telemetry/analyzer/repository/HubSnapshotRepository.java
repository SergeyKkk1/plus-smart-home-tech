package ru.yandex.practicum.telemetry.analyzer.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.yandex.practicum.telemetry.analyzer.entity.HubSnapshot;

public interface HubSnapshotRepository extends JpaRepository<HubSnapshot, String> {
}
