package ru.yandex.practicum.aggregator;

import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Service
public class SnapshotService {
    private final Map<String, SensorsSnapshotAvro> snapshots = new HashMap<>();

    public Optional<SensorsSnapshotAvro> prepare(SensorEventAvro event) {
        SensorsSnapshotAvro current = snapshots.get(event.getHubId());
        Map<String, SensorStateAvro> states = current == null
                ? new HashMap<>() : new HashMap<>(current.getSensorsState());
        SensorStateAvro previous = states.get(event.getId());
        if (previous != null && previous.getTimestamp().isAfter(event.getTimestamp())) {
            return Optional.empty();
        }
        states.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        SensorsSnapshotAvro updated = new SensorsSnapshotAvro(event.getHubId(), event.getTimestamp(), states);
        if (previous != null && previous.getData().equals(event.getPayload())) {
            // Запоминаем время последнего замера, чтобы не принять запоздавшее изменение.
            save(updated);
            return Optional.empty();
        }
        return Optional.of(updated);
    }

    public void save(SensorsSnapshotAvro snapshot) {
        snapshots.put(snapshot.getHubId(), snapshot);
    }
}
