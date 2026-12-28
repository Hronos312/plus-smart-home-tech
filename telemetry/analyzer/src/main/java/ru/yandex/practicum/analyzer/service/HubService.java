package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.util.HashSet;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubService {
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;

    @Transactional
    public void handle(HubEventAvro event) {
        String hubId = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> {
                if (!sensors.existsById(added.getId())) {
                    sensors.save(new Sensor(added.getId(), hubId));
                }
            }
            case DeviceRemovedEventAvro removed -> removeDevice(hubId, removed.getId());
            case ScenarioAddedEventAvro added -> saveScenario(hubId, added);
            case ScenarioRemovedEventAvro removed ->
                    scenarios.findByHubIdAndName(hubId, removed.getName()).ifPresent(this::removeScenario);
            default -> log.warn("Неизвестное событие хаба {}", hubId);
        }
    }

    private void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        Set<String> ids = new HashSet<>();
        event.getConditions().forEach(condition -> ids.add(condition.getSensorId()));
        event.getActions().forEach(action -> ids.add(action.getSensorId()));
        if (sensors.countByHubIdAndIdIn(hubId, ids) != ids.size()) {
            log.warn("Не все устройства сценария {} зарегистрированы в хабе {}", event.getName(), hubId);
            return;
        }

        Scenario scenario = scenarios.findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> new Scenario(hubId, event.getName()));
        clearRules(scenario);
        for (ScenarioConditionAvro item : event.getConditions()) {
            Condition condition = new Condition(item.getType(), item.getOperation(), toNumber(item.getValue()));
            scenario.getConditions().add(new ScenarioCondition(item.getSensorId(), conditions.save(condition)));
        }
        for (DeviceActionAvro item : event.getActions()) {
            Action action = new Action(item.getType(), item.getValue());
            scenario.getActions().add(new ScenarioAction(item.getSensorId(), actions.save(action)));
        }
        scenarios.save(scenario);
    }

    private Integer toNumber(Object value) {
        if (value instanceof Boolean flag) {
            return flag ? 1 : 0;
        }
        return (Integer) value;
    }

    private void removeDevice(String hubId, String sensorId) {
        if (!sensors.existsByIdAndHubId(sensorId, hubId)) {
            return;
        }
        // Удаление только одного условия могло бы запустить сценарий по неполному набору правил.
        for (Scenario scenario : scenarios.findByHubId(hubId)) {
            if (scenario.getConditions().stream().anyMatch(c -> c.getSensorId().equals(sensorId))
                    || scenario.getActions().stream().anyMatch(a -> a.getSensorId().equals(sensorId))) {
                removeScenario(scenario);
            }
        }
        sensors.deleteById(sensorId);
    }

    private void removeScenario(Scenario scenario) {
        clearRules(scenario);
        scenarios.delete(scenario);
    }

    private void clearRules(Scenario scenario) {
        scenario.getConditions().forEach(link -> conditions.delete(link.getCondition()));
        scenario.getActions().forEach(link -> actions.delete(link.getAction()));
        scenario.getConditions().clear();
        scenario.getActions().clear();
    }
}
