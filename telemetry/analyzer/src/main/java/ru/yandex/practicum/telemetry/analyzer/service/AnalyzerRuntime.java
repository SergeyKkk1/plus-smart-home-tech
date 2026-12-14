package ru.yandex.practicum.telemetry.analyzer.service;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

@Component
@RequiredArgsConstructor
public class AnalyzerRuntime {
    private final HubEventProcessor hubEvents;
    private final SnapshotProcessor snapshots;
    private final KafkaPollingLoop polling;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile boolean started;

    public void run() {
        started = true;
        try {
            var hubWorker = CompletableFuture.runAsync(hubEvents,
                            task -> Thread.ofPlatform().name("HubEventHandlerThread").start(task))
                    .whenComplete((ignored, failure) -> polling.stop());
            try {
                snapshots.start();
            } finally {
                polling.stop();
                hubWorker.join();
            }
        } finally {
            stopped.countDown();
        }
    }

    @PreDestroy
    void stop() {
        polling.stop();
        if (started) {
            try {
                stopped.await();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
