package ru.yandex.practicum.telemetry.analyzer.repository;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import ru.yandex.practicum.telemetry.analyzer.entity.PendingAction;

import java.util.List;
import java.util.Optional;

public interface PendingActionRepository extends JpaRepository<PendingAction, Long> {
    @Query("""
            select action.id from PendingAction action
            where action.topic = :topic and action.partitionId = :partition and action.snapshotOffset <= :offset
            order by action.snapshotOffset, action.id
            """)
    List<Long> findPendingIds(String topic, int partition, long offset);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select action from PendingAction action where action.id = :id")
    Optional<PendingAction> lockById(long id);
}
