package ru.yandex.practicum.collector.mapper;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.collector.model.hub.*;
import ru.yandex.practicum.collector.model.sensor.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class EventMapperTest {

    private final SensorEventMapper sensorMapper = new SensorEventMapper();
    private final HubEventMapper hubMapper = new HubEventMapper();

    private final Instant timestamp =
            Instant.parse("2024-08-06T15:11:24.157Z");

    @Test
    void shouldMapClimateSensorEvent() {
        ClimateSensorEvent event = new ClimateSensorEvent();
        initializeSensorEvent(event);

        event.setTemperatureC(24);
        event.setHumidity(60);
        event.setCo2Level(800);

        SensorEventAvro result = sensorMapper.toAvro(event);

        assertSensorFields(result);
        assertEquals(
                new ClimateSensorAvro(24, 60, 800),
                result.getPayload()
        );
    }

    @Test
    void shouldMapLightSensorEvent() {
        LightSensorEvent event = new LightSensorEvent();
        initializeSensorEvent(event);

        event.setLinkQuality(75);
        event.setLuminosity(59);

        SensorEventAvro result = sensorMapper.toAvro(event);

        assertSensorFields(result);
        assertEquals(
                new LightSensorAvro(75, 59),
                result.getPayload()
        );
    }

    @Test
    void shouldMapMotionSensorEvent() {
        MotionSensorEvent event = new MotionSensorEvent();
        initializeSensorEvent(event);

        event.setLinkQuality(80);
        event.setMotion(true);
        event.setVoltage(3000);

        SensorEventAvro result = sensorMapper.toAvro(event);

        assertSensorFields(result);
        assertEquals(
                new MotionSensorAvro(80, true, 3000),
                result.getPayload()
        );
    }

    @Test
    void shouldMapSwitchSensorEvent() {
        SwitchSensorEvent event = new SwitchSensorEvent();
        initializeSensorEvent(event);

        event.setState(true);

        SensorEventAvro result = sensorMapper.toAvro(event);

        assertSensorFields(result);
        assertEquals(
                new SwitchSensorAvro(true),
                result.getPayload()
        );
    }

    @Test
    void shouldMapTemperatureSensorEvent() {
        TemperatureSensorEvent event = new TemperatureSensorEvent();
        initializeSensorEvent(event);

        event.setTemperatureC(25);
        event.setTemperatureF(77);

        SensorEventAvro result = sensorMapper.toAvro(event);

        assertSensorFields(result);
        assertEquals(
                new TemperatureSensorAvro(
                        25,
                        77
                ),
                result.getPayload()
        );
    }

    @Test
    void shouldMapDeviceAddedEvent() {
        DeviceAddedEvent event = new DeviceAddedEvent();
        initializeHubEvent(event);

        event.setId("sensor-1");
        event.setDeviceType(DeviceType.MOTION_SENSOR);

        HubEventAvro result = hubMapper.toAvro(event);

        assertHubFields(result);
        assertEquals(
                new DeviceAddedEventAvro(
                        "sensor-1",
                        DeviceTypeAvro.MOTION_SENSOR
                ),
                result.getPayload()
        );
    }

    @Test
    void shouldMapDeviceRemovedEvent() {
        DeviceRemovedEvent event = new DeviceRemovedEvent();
        initializeHubEvent(event);

        event.setId("sensor-1");

        HubEventAvro result = hubMapper.toAvro(event);

        assertHubFields(result);
        assertEquals(
                new DeviceRemovedEventAvro("sensor-1"),
                result.getPayload()
        );
    }

    @Test
    void shouldMapScenarioAddedEvent() {
        ScenarioCondition motionCondition = new ScenarioCondition();
        motionCondition.setSensorId("motion-1");
        motionCondition.setType(ConditionType.MOTION);
        motionCondition.setOperation(ConditionOperation.EQUALS);
        motionCondition.setValue(1);

        ScenarioCondition lightCondition = new ScenarioCondition();
        lightCondition.setSensorId("light-1");
        lightCondition.setType(ConditionType.LUMINOSITY);
        lightCondition.setOperation(ConditionOperation.LOWER_THAN);
        lightCondition.setValue(50);

        DeviceAction action = new DeviceAction();
        action.setSensorId("switch-1");
        action.setType(ActionType.ACTIVATE);

        ScenarioAddedEvent event = new ScenarioAddedEvent();
        initializeHubEvent(event);

        event.setName("Turn on light");
        event.setConditions(List.of(motionCondition, lightCondition));
        event.setActions(List.of(action));

        HubEventAvro result = hubMapper.toAvro(event);

        assertHubFields(result);

        ScenarioAddedEventAvro payload = assertInstanceOf(
                ScenarioAddedEventAvro.class,
                result.getPayload()
        );

        assertEquals("Turn on light", payload.getName());

        assertEquals(
                List.of(
                        new ScenarioConditionAvro(
                                "motion-1",
                                ConditionTypeAvro.MOTION,
                                ConditionOperationAvro.EQUALS,
                                true
                        ),
                        new ScenarioConditionAvro(
                                "light-1",
                                ConditionTypeAvro.LUMINOSITY,
                                ConditionOperationAvro.LOWER_THAN,
                                50
                        )
                ),
                payload.getConditions()
        );

        assertEquals(
                List.of(new DeviceActionAvro(
                        "switch-1",
                        ActionTypeAvro.ACTIVATE,
                        null
                )),
                payload.getActions()
        );
    }

    @Test
    void shouldMapScenarioRemovedEvent() {
        ScenarioRemovedEvent event = new ScenarioRemovedEvent();
        initializeHubEvent(event);

        event.setName("Turn on light");

        HubEventAvro result = hubMapper.toAvro(event);

        assertHubFields(result);
        assertEquals(
                new ScenarioRemovedEventAvro("Turn on light"),
                result.getPayload()
        );
    }

    private void initializeSensorEvent(SensorEvent event) {
        event.setId("sensor-1");
        event.setHubId("hub-1");
        event.setTimestamp(timestamp);
    }

    private void initializeHubEvent(HubEvent event) {
        event.setHubId("hub-1");
        event.setTimestamp(timestamp);
    }

    private void assertSensorFields(SensorEventAvro result) {
        assertEquals("sensor-1", result.getId());
        assertEquals("hub-1", result.getHubId());
        assertEquals(timestamp, result.getTimestamp());
    }

    private void assertHubFields(HubEventAvro result) {
        assertEquals("hub-1", result.getHubId());
        assertEquals(timestamp, result.getTimestamp());
    }
}
