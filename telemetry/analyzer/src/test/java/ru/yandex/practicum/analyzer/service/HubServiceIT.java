package ru.yandex.practicum.analyzer.service;

import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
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

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import(HubService.class)
class HubServiceIT {
    @Autowired private HubService service;
    @Autowired private ScenarioRepository scenarios;
    @Autowired private SensorRepository sensors;
    @Autowired private ActionRepository actions;
    @Autowired private ConditionRepository conditions;
    @Autowired private EntityManager entityManager;

    @BeforeEach
    void registerDevices() {
        send("test-home", new DeviceAddedEventAvro("test-motion", DeviceTypeAvro.MOTION_SENSOR));
        send("test-home", new DeviceAddedEventAvro("test-lamp", DeviceTypeAvro.SWITCH_SENSOR));
        send("test-home", new DeviceAddedEventAvro("test-lamp", DeviceTypeAvro.SWITCH_SENSOR));
    }

    @Test
    void updateAndDeleteScenarioWithoutLeavingUnusedRules() {
        long initialActions = actions.count();
        long initialConditions = conditions.count();
        send("test-home", scenario("test-lamp", true));
        send("test-home", scenario("test-lamp", false));
        List<Scenario> saved = scenarios.findByHubId("test-home");
        assertThat(saved).hasSize(1);
        assertThat(saved.getFirst().getConditions().getFirst().getCondition().getValue()).isZero();
        assertThat(actions.count()).isEqualTo(initialActions + 1);
        assertThat(conditions.count()).isEqualTo(initialConditions + 1);

        send("test-home", new ScenarioRemovedEventAvro("test-light"));
        send("test-home", new ScenarioRemovedEventAvro("test-light"));
        assertThat(scenarios.findByHubId("test-home")).isEmpty();
        assertThat(actions.count()).isEqualTo(initialActions);
        assertThat(conditions.count()).isEqualTo(initialConditions);
        assertThat(sensors.existsById("test-lamp")).isTrue();
    }

    @Test
    void removeDependentScenarioOnlyForTheRightHub() {
        send("test-home", scenario("test-lamp", true));
        send("other-home", new DeviceRemovedEventAvro("test-motion"));
        assertThat(scenarios.findByHubId("test-home")).hasSize(1);
        send("test-home", new DeviceRemovedEventAvro("test-motion"));
        send("test-home", new DeviceRemovedEventAvro("test-motion"));
        assertThat(scenarios.findByHubId("test-home")).isEmpty();
        assertThat(sensors.existsById("test-motion")).isFalse();
        assertThat(sensors.existsById("test-lamp")).isTrue();
    }

    @Test
    void rejectsScenarioWithDeviceFromAnotherHub() {
        send("other-home", new DeviceAddedEventAvro("other-lamp", DeviceTypeAvro.SWITCH_SENSOR));
        send("test-home", scenario("other-lamp", true));
        assertThat(scenarios.findByHubId("test-home")).isEmpty();
    }

    private ScenarioAddedEventAvro scenario(String lamp, boolean detected) {
        ScenarioConditionAvro condition = new ScenarioConditionAvro("test-motion",
                ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, detected);
        DeviceActionAvro action = new DeviceActionAvro(lamp, ActionTypeAvro.ACTIVATE, null);
        return new ScenarioAddedEventAvro("test-light", List.of(condition), List.of(action));
    }

    private void send(String hub, Object payload) {
        service.handle(new HubEventAvro(hub, Instant.now(), payload));
        entityManager.flush();
        entityManager.clear();
    }
}
