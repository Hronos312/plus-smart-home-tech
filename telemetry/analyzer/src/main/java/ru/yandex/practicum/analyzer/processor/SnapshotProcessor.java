package ru.yandex.practicum.analyzer.processor;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.AvroReader;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Component
@RequiredArgsConstructor
public class SnapshotProcessor {
    private final ScenarioService scenarioService;
    private final HubRouterClient hubRouter;

    @KafkaListener(topics = "${topics.snapshots}", groupId = "${groups.snapshots}")
    public void process(byte[] bytes) {
        SensorsSnapshotAvro snapshot = AvroReader.read(bytes, SensorsSnapshotAvro.class);
        for (DeviceActionRequest request : scenarioService.findActions(snapshot)) {
            hubRouter.send(request);
        }
    }
}
