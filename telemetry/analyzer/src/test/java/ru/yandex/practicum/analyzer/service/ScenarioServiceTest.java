package ru.yandex.practicum.analyzer.service;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.EQUALS;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.GREATER_THAN;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.LOWER_THAN;

class ScenarioServiceTest {
    private final ConditionChecker checker = new ConditionChecker();
    private final ScenarioRepository repository = mock(ScenarioRepository.class);
    private final ScenarioService service = new ScenarioService(repository, checker);

    @Test
    void checksEveryConditionAndReturnsAllActionsForThisHub() {
        Scenario scenario = new Scenario("home", "Жарко");
        scenario.getConditions().add(new ScenarioCondition("climate",
                new Condition(ConditionTypeAvro.TEMPERATURE, GREATER_THAN, 25)));
        scenario.getConditions().add(new ScenarioCondition("climate",
                new Condition(ConditionTypeAvro.HUMIDITY, LOWER_THAN, 60)));
        scenario.getActions().add(new ScenarioAction("fan", new Action(ActionTypeAvro.ACTIVATE, null)));
        scenario.getActions().add(new ScenarioAction("ac", new Action(ActionTypeAvro.SET_VALUE, 20)));
        when(repository.findByHubId("home")).thenReturn(List.of(scenario));

        assertThat(service.findActions(snapshot("home", 25, 50))).isEmpty();
        assertThat(service.findActions(snapshot("home", 27, 60))).isEmpty();
        assertThat(service.findActions(snapshot("other", 27, 50))).isEmpty();
        List<DeviceActionRequest> requests = service.findActions(snapshot("home", 27, 50));

        assertThat(requests).hasSize(2);
        assertThat(requests.getFirst().getScenarioName()).isEqualTo("Жарко");
        assertThat(requests.getFirst().getHubId()).isEqualTo("home");
        assertThat(requests.getFirst().getAction().getSensorId()).isEqualTo("fan");
        assertThat(requests.getFirst().getAction().hasValue()).isFalse();
        assertThat(requests.getLast().getAction().getType()).isEqualTo(ActionTypeProto.SET_VALUE);
        assertThat(requests.getLast().getAction().getValue()).isEqualTo(20);
    }

    @Test
    void missingOrWrongReadingDoesNotMatch() {
        Condition condition = new Condition(ConditionTypeAvro.MOTION, EQUALS, 0);
        assertThat(checker.matches(condition, null)).isFalse();
        assertThat(checker.matches(condition, state(new SwitchSensorAvro(false)))).isFalse();
        assertThat(checker.matches(new Condition(ConditionTypeAvro.MOTION, EQUALS, null),
                state(new MotionSensorAvro(90, false, 3)))).isFalse();
    }

    @Test
    void usesTheRightFieldForEachSensor() {
        checkEquals(ConditionTypeAvro.MOTION, 1, new MotionSensorAvro(10, true, 3));
        checkEquals(ConditionTypeAvro.SWITCH, 0, new SwitchSensorAvro(false));
        checkEquals(ConditionTypeAvro.LUMINOSITY, 300, new LightSensorAvro(10, 300));
        checkEquals(ConditionTypeAvro.CO2LEVEL, 750, new ClimateSensorAvro(22, 65, 750));
        checkEquals(ConditionTypeAvro.TEMPERATURE, 20, new TemperatureSensorAvro(20, 68));
    }

    private void checkEquals(ConditionTypeAvro type, int value, Object data) {
        assertThat(checker.matches(new Condition(type, EQUALS, value), state(data))).isTrue();
    }

    private SensorStateAvro state(Object data) {
        return new SensorStateAvro(Instant.EPOCH, data);
    }

    private SensorsSnapshotAvro snapshot(String hubId, int temperature, int humidity) {
        return new SensorsSnapshotAvro(hubId, Instant.EPOCH,
                Map.of("climate", state(new ClimateSensorAvro(temperature, humidity, 500))));
    }
}
