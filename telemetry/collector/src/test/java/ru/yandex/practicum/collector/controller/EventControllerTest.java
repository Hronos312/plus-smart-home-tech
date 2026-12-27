package ru.yandex.practicum.collector.controller;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import ru.yandex.practicum.collector.model.hub.DeviceAddedEvent;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.LightSensorEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.collector.service.CollectorService;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(EventController.class)
class EventControllerTest {

    private static final String SENSOR_JSON = """
            {"id":"sensor-1","hubId":"hub-1","type":"LIGHT_SENSOR_EVENT",
             "linkQuality":75,"luminosity":59}
            """;

    private static final String HUB_JSON = """
            {"hubId":"hub-1","id":"sensor-1","deviceType":"MOTION_SENSOR","type":"DEVICE_ADDED"}
            """;

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private CollectorService collectorService;

    @Test
    void shouldCollectSensorEventAsynchronously() throws Exception {
        CompletableFuture<Void> future = new CompletableFuture<>();
        when(collectorService.collectSensorEvent(any(SensorEvent.class))).thenReturn(future);

        MvcResult result = mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON).content(SENSOR_JSON))
                .andExpect(request().asyncStarted())
                .andReturn();

        assertFalse(future.isDone());
        verify(collectorService).collectSensorEvent(argThat(event ->
                event instanceof LightSensorEvent light
                        && light.getLuminosity() == 59
                        && light.getLinkQuality() == 75
                        && "hub-1".equals(light.getHubId())
                        && "sensor-1".equals(light.getId())
                        && light.getTimestamp() != null));

        future.complete(null);
        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isOk()).andExpect(content().string(""));
    }

    @Test
    void shouldCollectHubEventAsynchronously() throws Exception {
        CompletableFuture<Void> future = new CompletableFuture<>();
        when(collectorService.collectHubEvent(any(HubEvent.class))).thenReturn(future);

        MvcResult result = mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON).content(HUB_JSON))
                .andExpect(request().asyncStarted())
                .andReturn();

        assertFalse(future.isDone());
        verify(collectorService).collectHubEvent(argThat(event ->
                event instanceof DeviceAddedEvent device
                        && "sensor-1".equals(device.getId())
                        && "hub-1".equals(device.getHubId())
                        && device.getTimestamp() != null));

        future.complete(null);
        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isOk()).andExpect(content().string(""));
    }

    @Test
    void shouldReturnServerErrorWhenPublishingFails() throws Exception {
        CompletableFuture<Void> sensorFuture = new CompletableFuture<>();
        CompletableFuture<Void> hubFuture = new CompletableFuture<>();
        when(collectorService.collectSensorEvent(any(SensorEvent.class))).thenReturn(sensorFuture);
        when(collectorService.collectHubEvent(any(HubEvent.class))).thenReturn(hubFuture);

        MvcResult sensorResult = mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON).content(SENSOR_JSON))
                .andExpect(request().asyncStarted()).andReturn();
        MvcResult hubResult = mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON).content(HUB_JSON))
                .andExpect(request().asyncStarted()).andReturn();

        sensorFuture.completeExceptionally(new IllegalStateException("Kafka недоступна"));
        hubFuture.completeExceptionally(new IllegalStateException("Kafka недоступна"));

        mockMvc.perform(asyncDispatch(sensorResult)).andExpect(status().isInternalServerError());
        mockMvc.perform(asyncDispatch(hubResult)).andExpect(status().isInternalServerError());
    }

    @Test
    void shouldValidateRequiredSensorFields() throws Exception {
        String[] invalidEvents = {
                "{\"type\":\"LIGHT_SENSOR_EVENT\",\"hubId\":\"hub-1\"}",
                "{\"type\":\"LIGHT_SENSOR_EVENT\",\"id\":\"sensor-1\",\"hubId\":\" \"}",
                "{\"type\":\"LIGHT_SENSOR_EVENT\",\"id\":\"sensor-1\",\"hubId\":\"hub-1\",\"timestamp\":null}",
                "{\"type\":\"CLIMATE_SENSOR_EVENT\",\"id\":\"sensor-1\",\"hubId\":\"hub-1\"}",
                "{\"type\":\"MOTION_SENSOR_EVENT\",\"id\":\"sensor-1\",\"hubId\":\"hub-1\"}",
                "{\"type\":\"SWITCH_SENSOR_EVENT\",\"id\":\"sensor-1\",\"hubId\":\"hub-1\"}",
                "{\"type\":\"TEMPERATURE_SENSOR_EVENT\",\"id\":\"sensor-1\",\"hubId\":\"hub-1\"}"
        };

        for (String json : invalidEvents) {
            mockMvc.perform(post("/events/sensors").contentType(MediaType.APPLICATION_JSON).content(json))
                    .andExpect(status().isBadRequest()).andExpect(request().asyncNotStarted());
        }
        verifyNoInteractions(collectorService);
    }

    @Test
    void shouldValidateHubEventsAndNestedScenarioFields() throws Exception {
        String scenario = """
                {"type":"SCENARIO_ADDED","hubId":"hub-1","name":"Свет",
                 "conditions":[{"sensorId":"motion-1","type":"MOTION","operation":"EQUALS","value":1}],
                 "actions":[{"sensorId":"switch-1","type":"ACTIVATE"}]}
                """;
        String[] invalidEvents = {
                HUB_JSON.replace("\"deviceType\":\"MOTION_SENSOR\",", ""),
                "{\"type\":\"DEVICE_REMOVED\",\"hubId\":\"hub-1\"}",
                "{\"type\":\"SCENARIO_REMOVED\",\"hubId\":\"hub-1\",\"name\":\"аб\"}",
                scenario.replace("\"Свет\"", "\"аб\""),
                scenario.replace("[{\"sensorId\":\"motion-1\",\"type\":\"MOTION\",\"operation\":\"EQUALS\",\"value\":1}]", "[]"),
                scenario.replace("[{\"sensorId\":\"switch-1\",\"type\":\"ACTIVATE\"}]", "[]"),
                scenario.replace("\"sensorId\":\"motion-1\",", ""),
                scenario.replace("\"operation\":\"EQUALS\",", ""),
                scenario.replace("\"type\":\"ACTIVATE\"", "\"type\":null"),
                scenario.replace("{\"sensorId\":\"switch-1\",\"type\":\"ACTIVATE\"}", "null")
        };

        for (String json : invalidEvents) {
            mockMvc.perform(post("/events/hubs").contentType(MediaType.APPLICATION_JSON).content(json))
                    .andExpect(status().isBadRequest()).andExpect(request().asyncNotStarted());
        }
        verifyNoInteractions(collectorService);
    }

    @Test
    void shouldRejectMalformedJsonAndUnknownEventTypes() throws Exception {
        for (String endpoint : new String[]{"/events/sensors", "/events/hubs"}) {
            for (String json : new String[]{"{", "{}", "null", "{\"type\":\"UNKNOWN_EVENT\"}"}) {
                mockMvc.perform(post(endpoint).contentType(MediaType.APPLICATION_JSON).content(json))
                        .andExpect(status().isBadRequest()).andExpect(request().asyncNotStarted());
            }
            mockMvc.perform(post(endpoint).contentType(MediaType.TEXT_PLAIN).content("{}"))
                    .andExpect(status().isUnsupportedMediaType());
        }
        verifyNoInteractions(collectorService);
    }
}
