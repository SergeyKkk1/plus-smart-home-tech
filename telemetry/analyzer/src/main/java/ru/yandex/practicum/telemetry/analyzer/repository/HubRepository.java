package ru.yandex.practicum.telemetry.analyzer.repository;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import ru.yandex.practicum.telemetry.analyzer.entity.Hub;

public interface HubRepository extends JpaRepository<Hub, String> {
    @Modifying
    @Query(value = "INSERT INTO hubs (id) VALUES (:id) ON CONFLICT (id) DO NOTHING", nativeQuery = true)
    void ensureExists(String id);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select hub from Hub hub where hub.id = :id")
    Hub lockById(String id);
}
