package ru.yandex.practicum.collector.mapper;

import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class EventMapperTest {
    private final SensorEventMapper sensors = new SensorEventMapper();
    private final HubEventMapper hubs = new HubEventMapper();
    private final Timestamp time = Timestamp.newBuilder().setSeconds(123).setNanos(456000000).build();

    private SensorEventProto.Builder sensor() {
        return SensorEventProto.newBuilder().setId("sensor").setHubId("home").setTimestamp(time);
    }

    private HubEventProto.Builder hub() {
        return HubEventProto.newBuilder().setHubId("home").setTimestamp(time);
    }

    @Test
    void mapsEverySensor() {
        var climate = sensor().setClimateSensor(ClimateSensorProto.newBuilder()
                .setTemperatureC(19).setHumidity(48).setCo2Level(600)).build();
        var result = sensors.toAvro(climate);
        assertEquals("sensor", result.getId());
        assertEquals("home", result.getHubId());
        assertEquals(Instant.ofEpochMilli(123456), result.getTimestamp());
        assertEquals(new ClimateSensorAvro(19, 48, 600), result.getPayload());
        assertEquals(new LightSensorAvro(72, 540), sensors.toAvro(sensor().setLightSensor(
                LightSensorProto.newBuilder().setLinkQuality(72).setLuminosity(540)).build()).getPayload());
        assertEquals(new MotionSensorAvro(64, true, 12), sensors.toAvro(sensor().setMotionSensor(
                MotionSensorProto.newBuilder().setLinkQuality(64).setMotion(true).setVoltage(12)).build()).getPayload());
        assertEquals(new TemperatureSensorAvro(-5, 23), sensors.toAvro(sensor().setTemperatureSensor(
                TemperatureSensorProto.newBuilder().setTemperatureC(-5).setTemperatureF(23)).build()).getPayload());
        assertEquals(new SwitchSensorAvro(false), sensors.toAvro(sensor().setSwitchSensor(
                SwitchSensorProto.getDefaultInstance()).build()).getPayload());
    }

    @Test
    void mapsDeviceChangesAndScenarioRemoval() {
        var device = DeviceAddedEventProto.newBuilder().setId("sensor").setType(DeviceTypeProto.LIGHT_SENSOR);
        assertEquals(new DeviceAddedEventAvro("sensor", DeviceTypeAvro.LIGHT_SENSOR),
                hubs.toAvro(hub().setDeviceAdded(device).build()).getPayload());
        assertEquals(new DeviceRemovedEventAvro("sensor"), hubs.toAvro(hub().setDeviceRemoved(
                DeviceRemovedEventProto.newBuilder().setId("sensor")).build()).getPayload());
        assertEquals(new ScenarioRemovedEventAvro("Night"), hubs.toAvro(hub().setScenarioRemoved(
                ScenarioRemovedEventProto.newBuilder().setName("Night")).build()).getPayload());
    }

    @Test
    void preservesFalseZeroAndMissingValues() {
        var scenario = ScenarioAddedEventProto.newBuilder().setName("Night")
                .addCondition(ScenarioConditionProto.newBuilder().setSensorId("motion").setBoolValue(false))
                .addCondition(ScenarioConditionProto.newBuilder().setSensorId("temp")
                        .setType(ConditionTypeProto.TEMPERATURE).setOperation(ConditionOperationProto.LOWER_THAN)
                        .setIntValue(0))
                .addCondition(ScenarioConditionProto.newBuilder().setSensorId("switch").setType(ConditionTypeProto.SWITCH))
                .addAction(DeviceActionProto.newBuilder().setSensorId("lamp").setType(ActionTypeProto.ACTIVATE))
                .addAction(DeviceActionProto.newBuilder().setSensorId("ac").setType(ActionTypeProto.SET_VALUE).setValue(0));
        var result = (ScenarioAddedEventAvro) hubs.toAvro(hub().setScenarioAdded(scenario).build()).getPayload();
        assertEquals(false, result.getConditions().get(0).getValue());
        assertEquals(0, result.getConditions().get(1).getValue());
        assertEquals(ConditionOperationAvro.LOWER_THAN, result.getConditions().get(1).getOperation());
        assertNull(result.getConditions().get(2).getValue());
        assertNull(result.getActions().get(0).getValue());
        assertEquals(0, result.getActions().get(1).getValue().intValue());
    }

    @Test
    void rejectsInvalidEvents() {
        assertThrows(IllegalArgumentException.class, () -> hubs.toAvro(hub().build()));
        assertThrows(IllegalArgumentException.class, () -> sensors.toAvro(sensor().build()));
        assertThrows(IllegalArgumentException.class, () -> sensors.toAvro(sensor().clearTimestamp()
                .setSwitchSensor(SwitchSensorProto.getDefaultInstance()).build()));
        assertThrows(IllegalArgumentException.class, () -> hubs.toAvro(hub().setDeviceAdded(
                DeviceAddedEventProto.newBuilder().setId("sensor").setTypeValue(99)).build()));
        assertThrows(IllegalArgumentException.class, () -> hubs.toAvro(hub().setScenarioAdded(
                ScenarioAddedEventProto.newBuilder().setName("Empty")).build()));
    }
}
