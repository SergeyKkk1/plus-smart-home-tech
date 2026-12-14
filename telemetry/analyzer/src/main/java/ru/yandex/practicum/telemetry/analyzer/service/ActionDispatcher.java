package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.telemetry.analyzer.repository.PendingActionRepository;

@Service
@RequiredArgsConstructor
public class ActionDispatcher {
    private final PendingActionRepository actions;
    private final HubRouterClient router;

    @Transactional
    public void send(long id) {
        actions.lockById(id).ifPresent(action -> {
            router.execute(action);
            actions.delete(action);
        });
    }
}
