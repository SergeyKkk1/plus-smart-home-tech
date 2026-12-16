package ru.yandex.practicum.telemetry.analyzer.service;

import io.grpc.StatusRuntimeException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.telemetry.analyzer.entity.PendingAction;
import ru.yandex.practicum.telemetry.analyzer.repository.PendingActionRepository;

import java.util.ArrayList;
import java.util.List;

@Service
@RequiredArgsConstructor
public class ActionDispatcher {
    private final PendingActionRepository actions;
    private final HubRouterClient router;

    @Transactional(noRollbackFor = StatusRuntimeException.class)
    public void sendBatch(String topic, int partition, long offset) {
        List<PendingAction> pending = actions.lockPendingForDispatch(topic, partition, offset);
        List<Long> acknowledgedIds = new ArrayList<>(pending.size());
        try {
            for (PendingAction action : pending) {
                router.execute(action);
                acknowledgedIds.add(action.getId());
            }
        } finally {
            if (!acknowledgedIds.isEmpty()) {
                actions.deleteAllByIdInBatch(acknowledgedIds);
            }
        }
    }
}
