package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.model.hub.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Component
public class HubEventMapper {

    public HubEventAvro toAvro(HubEvent event) {
        SpecificRecord payload = switch (event) {
            case DeviceAddedEvent deviceAdded -> new DeviceAddedEventAvro(
                    deviceAdded.getId(),
                    DeviceTypeAvro.valueOf(deviceAdded.getDeviceType().name())
            );

            case DeviceRemovedEvent deviceRemoved -> new DeviceRemovedEventAvro(
                    deviceRemoved.getId()
            );

            case ScenarioAddedEvent scenarioAdded -> new ScenarioAddedEventAvro(
                    scenarioAdded.getName(),
                    scenarioAdded.getConditions().stream()
                            .map(this::mapCondition)
                            .toList(),
                    scenarioAdded.getActions().stream()
                            .map(this::mapAction)
                            .toList()
            );

            case ScenarioRemovedEvent scenarioRemoved -> new ScenarioRemovedEventAvro(
                    scenarioRemoved.getName()
            );

            default -> throw new IllegalArgumentException("Неподдерживаемый тип события хаба: " + event.getType());
        };

        return new HubEventAvro(event.getHubId(), event.getTimestamp(), payload);
    }

    private ScenarioConditionAvro mapCondition(ScenarioCondition condition) {
        return new ScenarioConditionAvro(
                condition.getSensorId(),
                ConditionTypeAvro.valueOf(condition.getType().name()),
                ConditionOperationAvro.valueOf(condition.getOperation().name()),
                mapConditionValue(condition)
        );
    }

    private DeviceActionAvro mapAction(DeviceAction action) {
        return new DeviceActionAvro(
                action.getSensorId(),
                ActionTypeAvro.valueOf(action.getType().name()),
                action.getValue()
        );
    }

    private Object mapConditionValue(ScenarioCondition condition) {
        Integer value = condition.getValue();

        if (value == null) {
            return null;
        }

        if (condition.getType() == ConditionType.MOTION || condition.getType() == ConditionType.SWITCH) {
            if (value == 0 || value == 1) {
                return value == 1;
            }
        }

        return value;
    }
}