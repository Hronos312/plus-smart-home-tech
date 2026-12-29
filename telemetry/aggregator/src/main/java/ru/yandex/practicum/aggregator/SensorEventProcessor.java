package ru.yandex.practicum.aggregator;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.AvroReader;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Component
@RequiredArgsConstructor
public class SensorEventProcessor {
    private final SnapshotService snapshots;
    private final KafkaTemplate<String, SensorsSnapshotAvro> producer;

    @Value("${topics.snapshots}")
    private String snapshotTopic;

    @KafkaListener(topics = "${topics.sensors}")
    public void process(byte[] bytes) {
        SensorEventAvro event = AvroReader.read(bytes, SensorEventAvro.class);
        snapshots.prepare(event).ifPresent(snapshot -> {
            // При сбое Kafka повторная обработка должна снова сформировать снимок.
            producer.send(snapshotTopic, snapshot.getHubId(), snapshot).join();
            snapshots.save(snapshot);
        });
    }
}
