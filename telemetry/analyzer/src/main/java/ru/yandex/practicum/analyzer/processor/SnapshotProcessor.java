package ru.yandex.practicum.analyzer.processor;

import io.grpc.StatusRuntimeException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotProcessor {
    private final ScenarioService scenarioService;
    private final HubRouterClient hubRouter;

    @KafkaListener(topics = "${topics.snapshots}", groupId = "${groups.snapshots}",
            containerFactory = "snapshotListenerFactory")
    public void process(ConsumerRecord<String, byte[]> record) {
        var snapshot = KafkaRecordReader.read(record, SensorsSnapshotAvro.class);
        if (snapshot.isEmpty()) {
            return;
        }

        for (DeviceActionRequest request : scenarioService.findActions(snapshot.get())) {
            try {
                hubRouter.send(request);
            } catch (StatusRuntimeException e) {
                // При тайм-ауте хаб мог выполнить команду. Повтор INVERSE отменил бы её.
                log.error("Нет подтверждения команды. hub={}, scenario={}, device={}, action={}, status={}, "
                                + "partition={}, offset={}",
                        request.getHubId(), request.getScenarioName(), request.getAction().getSensorId(),
                        request.getAction().getType(), e.getStatus().getCode(), record.partition(), record.offset(), e);
            }
        }
    }
}
