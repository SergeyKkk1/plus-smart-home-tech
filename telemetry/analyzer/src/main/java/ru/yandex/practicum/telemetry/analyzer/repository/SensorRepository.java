package ru.yandex.practicum.telemetry.analyzer.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import ru.yandex.practicum.telemetry.analyzer.entity.Sensor;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface SensorRepository extends JpaRepository<Sensor, String> {
    List<Sensor> findByIdInAndHubIdAndActiveTrue(Collection<String> ids, String hubId);

    Optional<Sensor> findByIdAndHubId(String id, String hubId);

    @Modifying
    @Query(value = """
            INSERT INTO sensors (id, hub_id, type, active) VALUES (:id, :hubId, :type, TRUE)
            ON CONFLICT (id) DO UPDATE SET type = EXCLUDED.type, active = TRUE
            WHERE sensors.hub_id = EXCLUDED.hub_id
            """, nativeQuery = true)
    int register(String id, String hubId, String type);
}
