package ru.yandex.practicum.aggregator;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.AvroReader;
import ru.yandex.practicum.kafka.AvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotServiceTest {
    private final SnapshotService service = new SnapshotService();

    @Test
    void keepsSeparateSnapshotsAndDoesNotMutatePreviousVersion() {
        SensorsSnapshotAvro first = save("a", "lamp", 1, true);
        SensorsSnapshotAvro second = save("a", "fan", 2, false);
        SensorsSnapshotAvro other = save("b", "lamp", 3, false);

        assertThat(first.getSensorsState()).containsOnlyKeys("lamp");
        assertThat(second.getSensorsState()).containsOnlyKeys("lamp", "fan");
        assertThat(other.getSensorsState()).containsOnlyKeys("lamp");
        assertThat(other.getHubId()).isEqualTo("b");
        byte[] bytes = new AvroSerializer().serialize("snapshots", second);
        assertThat(AvroReader.read(bytes, SensorsSnapshotAvro.class)).isEqualTo(second);
    }

    @Test
    void skipsDuplicatesAndOutdatedReadings() {
        save("a", "lamp", 5, true);
        assertThat(service.prepare(event("a", "lamp", 4, false))).isEmpty();
        assertThat(service.prepare(event("a", "lamp", 5, true))).isEmpty();
        assertThat(service.prepare(event("a", "lamp", 7, true))).isEmpty();
        assertThat(service.prepare(event("a", "lamp", 6, false))).isEmpty();
        assertThat(service.prepare(event("a", "lamp", 8, false))).isPresent();
    }

    @Test
    void canRetryBeforeKafkaConfirmsPublication() {
        SensorEventAvro event = event("a", "lamp", 1, true);
        assertThat(service.prepare(event)).isPresent();
        assertThat(service.prepare(event)).isPresent();
    }

    private SensorsSnapshotAvro save(String hub, String id, int time, boolean state) {
        SensorsSnapshotAvro snapshot = service.prepare(event(hub, id, time, state)).orElseThrow();
        service.save(snapshot);
        return snapshot;
    }

    private SensorEventAvro event(String hub, String id, int time, boolean state) {
        return new SensorEventAvro(id, hub, Instant.ofEpochSecond(time), new SwitchSensorAvro(state));
    }
}
