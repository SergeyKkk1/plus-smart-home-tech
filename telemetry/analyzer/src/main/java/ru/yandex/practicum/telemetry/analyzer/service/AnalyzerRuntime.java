package ru.yandex.practicum.telemetry.analyzer.service;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.function.BooleanSupplier;

@Component
@RequiredArgsConstructor
public class AnalyzerRuntime {
    private final HubEventProcessor hubEvents;
    private final SnapshotProcessor snapshots;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile boolean started;
    private volatile boolean stopping;

    public void run() {
        started = true;
        BooleanSupplier stopRequested = () -> stopping;
        try {
            var hubWorker = CompletableFuture.runAsync(() -> hubEvents.run(stopRequested),
                            task -> Thread.ofPlatform().name("HubEventHandlerThread").start(task))
                    .whenComplete((ignored, failure) -> stopping = true);
            try {
                snapshots.start(stopRequested);
            } finally {
                stopping = true;
                hubWorker.join();
            }
        } finally {
            stopped.countDown();
        }
    }

    @PreDestroy
    private void stop() {
        stopping = true;
        if (started) {
            try {
                stopped.await();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
