package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import static ru.yandex.practicum.collector.mapper.EventFields.required;
import static ru.yandex.practicum.collector.mapper.EventFields.timestamp;

@Component
public class HubEventMapper {

    public HubEventAvro toAvro(HubEventProto event) {
        SpecificRecord payload = switch (event.getPayloadCase()) {
            case DEVICE_ADDED -> {
                var device = event.getDeviceAdded();
                yield new DeviceAddedEventAvro(required(device.getId(), "device.id"),
                        DeviceTypeAvro.valueOf(device.getType().name()));
            }
            case DEVICE_REMOVED -> new DeviceRemovedEventAvro(
                    required(event.getDeviceRemoved().getId(), "device.id"));
            case SCENARIO_ADDED -> mapScenario(event.getScenarioAdded());
            case SCENARIO_REMOVED -> new ScenarioRemovedEventAvro(
                    scenarioName(event.getScenarioRemoved().getName()));
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Не указано событие хаба");
        };

        return new HubEventAvro(required(event.getHubId(), "hub_id"),
                timestamp(event.hasTimestamp(), event.getTimestamp()), payload);
    }

    private String scenarioName(String name) {
        if (name.isBlank() || name.length() < 3) {
            throw new IllegalArgumentException("Название сценария должно содержать минимум 3 символа");
        }
        return name;
    }

    private ScenarioAddedEventAvro mapScenario(ScenarioAddedEventProto scenario) {
        if (scenario.getConditionCount() == 0 || scenario.getActionCount() == 0) {
            throw new IllegalArgumentException("У сценария должны быть условия и действия");
        }
        return new ScenarioAddedEventAvro(scenarioName(scenario.getName()),
                scenario.getConditionList().stream().map(this::mapCondition).toList(),
                scenario.getActionList().stream().map(this::mapAction).toList());
    }

    private ScenarioConditionAvro mapCondition(ScenarioConditionProto condition) {
        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };
        return new ScenarioConditionAvro(required(condition.getSensorId(), "condition.sensor_id"),
                ConditionTypeAvro.valueOf(condition.getType().name()),
                ConditionOperationAvro.valueOf(condition.getOperation().name()), value);
    }

    private DeviceActionAvro mapAction(DeviceActionProto action) {
        return new DeviceActionAvro(required(action.getSensorId(), "action.sensor_id"),
                ActionTypeAvro.valueOf(action.getType().name()),
                action.hasValue() ? action.getValue() : null);
    }
}
