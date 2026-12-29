package ru.yandex.practicum.analyzer.processor;

import io.grpc.Status;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.service.HubService;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.AvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class ProcessorTest {
    private final HubService hubs = mock(HubService.class);
    private final ScenarioService scenarios = mock(ScenarioService.class);
    private final HubRouterClient router = mock(HubRouterClient.class);
    private final HubEventProcessor hubProcessor = new HubEventProcessor(hubs);
    private final SnapshotProcessor snapshotProcessor = new SnapshotProcessor(scenarios, router);
    private final SensorsSnapshotAvro snapshot = new SensorsSnapshotAvro("home", Instant.EPOCH, Map.of());

    @Test
    void continuesAfterTimeoutWithoutRepeatingPreviousCommands() {
        var first = command("lamp");
        var second = command("fan");
        var third = command("heater");
        when(scenarios.findActions(snapshot)).thenReturn(List.of(first, second, third));
        doThrow(Status.DEADLINE_EXCEEDED.asRuntimeException()).when(router).send(second);

        snapshotProcessor.process(record("snapshots", snapshot));

        verify(router).send(first);
        verify(router).send(second);
        verify(router).send(third);
        verifyNoMoreInteractions(router);
    }

    @Test
    void skipsBrokenMessagesAndProcessesTheNextRecords() {
        hubProcessor.process(new ConsumerRecord<>("hubs", 0, 0, "home", new byte[]{2}));
        snapshotProcessor.process(new ConsumerRecord<>("snapshots", 0, 0, "home", new byte[]{2}));
        verifyNoInteractions(hubs, scenarios, router);

        var event = new HubEventAvro("home", Instant.EPOCH, new DeviceRemovedEventAvro("lamp"));
        hubProcessor.process(record("hubs", event));
        snapshotProcessor.process(record("snapshots", snapshot));

        verify(hubs).handle(event);
        verify(scenarios).findActions(snapshot);
    }

    @Test
    void doesNotTreatServiceErrorsAsBrokenAvro() {
        var event = new HubEventAvro("home", Instant.EPOCH, new DeviceRemovedEventAvro("lamp"));
        doThrow(IllegalArgumentException.class).when(hubs).handle(event);
        when(scenarios.findActions(snapshot)).thenThrow(IllegalArgumentException.class);

        assertThrows(IllegalArgumentException.class, () -> hubProcessor.process(record("hubs", event)));
        assertThrows(IllegalArgumentException.class, () -> snapshotProcessor.process(record("snapshots", snapshot)));
        verifyNoInteractions(router);
    }

    private ConsumerRecord<String, byte[]> record(String topic, SpecificRecord value) {
        byte[] bytes = new AvroSerializer().serialize(topic, value);
        return new ConsumerRecord<>(topic, 0, 1, "home", bytes);
    }

    private DeviceActionRequest command(String sensorId) {
        return DeviceActionRequest.newBuilder()
                .setHubId("home")
                .setScenarioName("light")
                .setAction(DeviceActionProto.newBuilder().setSensorId(sensorId).setType(ActionTypeProto.INVERSE))
                .build();
    }
}
