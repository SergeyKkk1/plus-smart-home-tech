package ru.yandex.practicum.telemetry.analyzer.repository;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class SnapshotOffsetRepository {
    private final JdbcClient jdbc;

    public boolean advance(String topic, int partition, long offset) {
        return jdbc.sql("""
                INSERT INTO snapshot_offsets (topic, partition_id, processed_offset)
                VALUES (:topic, :partition, :offset)
                ON CONFLICT (topic, partition_id) DO UPDATE SET processed_offset = EXCLUDED.processed_offset
                WHERE snapshot_offsets.processed_offset < EXCLUDED.processed_offset
                """)
                .param("topic", topic)
                .param("partition", partition)
                .param("offset", offset)
                .update() == 1;
    }
}
