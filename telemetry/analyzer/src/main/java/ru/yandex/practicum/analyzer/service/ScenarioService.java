package ru.yandex.practicum.analyzer.service;

import com.google.protobuf.Timestamp;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Service
@RequiredArgsConstructor
public class ScenarioService {
    private final ScenarioRepository scenarios;
    private final ConditionChecker checker;

    @Transactional(readOnly = true)
    public List<DeviceActionRequest> findActions(SensorsSnapshotAvro snapshot) {
        List<DeviceActionRequest> requests = new ArrayList<>();
        for (Scenario scenario : scenarios.findByHubId(snapshot.getHubId())) {
            boolean matches = !scenario.getConditions().isEmpty() && scenario.getConditions().stream()
                    .allMatch(link -> checker.matches(link.getCondition(),
                            snapshot.getSensorsState().get(link.getSensorId())));
            if (matches) {
                for (ScenarioAction link : scenario.getActions()) {
                    requests.add(buildRequest(scenario, link));
                }
            }
        }
        return requests;
    }

    private DeviceActionRequest buildRequest(Scenario scenario, ScenarioAction link) {
        Action action = link.getAction();
        DeviceActionProto.Builder command = DeviceActionProto.newBuilder()
                .setSensorId(link.getSensorId())
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            command.setValue(action.getValue());
        }
        Instant now = Instant.now();
        return DeviceActionRequest.newBuilder()
                .setHubId(scenario.getHubId())
                .setScenarioName(scenario.getName())
                .setAction(command)
                .setTimestamp(Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()))
                .build();
    }
}
