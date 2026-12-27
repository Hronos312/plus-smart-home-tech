package ru.yandex.practicum.collector.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidTypeIdException;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.collector.model.hub.*;
import ru.yandex.practicum.collector.model.sensor.*;

import static org.junit.jupiter.api.Assertions.*;

class EventDeserializationTest {

    private final ObjectMapper objectMapper =
            new ObjectMapper().findAndRegisterModules();

    @Test
    void shouldDeserializeLightSensorEvent() throws Exception {
        String json = """
                {
                    "id": "sensor.light.3",
                    "hubId": "hub-2",
                    "timestamp": "2024-08-06T15:11:24.157Z",
                    "linkQuality": 75,
                    "luminosity": 59,
                    "type": "LIGHT_SENSOR_EVENT"
                }
                """;

        SensorEvent event =
                objectMapper.readValue(json, SensorEvent.class);

        LightSensorEvent lightEvent =
                assertInstanceOf(LightSensorEvent.class, event);

        assertEquals("sensor.light.3", lightEvent.getId());
        assertEquals("hub-2", lightEvent.getHubId());
        assertEquals(75, lightEvent.getLinkQuality());
        assertEquals(59, lightEvent.getLuminosity());
        assertEquals(
                SensorEventType.LIGHT_SENSOR_EVENT,
                lightEvent.getType()
        );
    }

    @Test
    void shouldDeserializeDeviceAddedEvent() throws Exception {
        String json = """
                {
                    "hubId": "hub-1",
                    "id": "sensor-1",
                    "deviceType": "MOTION_SENSOR",
                    "type": "DEVICE_ADDED"
                }
                """;

        HubEvent event =
                objectMapper.readValue(json, HubEvent.class);

        DeviceAddedEvent deviceEvent =
                assertInstanceOf(DeviceAddedEvent.class, event);

        assertEquals("hub-1", deviceEvent.getHubId());
        assertEquals("sensor-1", deviceEvent.getId());
        assertEquals(DeviceType.MOTION_SENSOR,
                deviceEvent.getDeviceType());
        assertNotNull(deviceEvent.getTimestamp());
    }

    @Test
    void shouldRejectUnknownEventType() {
        String json = """
                {
                    "id": "sensor-1",
                    "hubId": "hub-1",
                    "type": "UNKNOWN_EVENT"
                }
                """;

        assertThrows(
                InvalidTypeIdException.class,
                () -> objectMapper.readValue(json, SensorEvent.class)
        );
    }
}