package ru.yandex.practicum.collector.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.config.KafkaProperties;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaEventPublisher {

    private final Producer<String, SpecificRecord> producer;
    private final KafkaProperties properties;

    public CompletableFuture<RecordMetadata> publishSensorEvent(SensorEventAvro event) {
        return publish(
                properties.topics().sensors(),
                event.getHubId(),
                event.getTimestamp().toEpochMilli(),
                event
        );
    }

    public CompletableFuture<RecordMetadata> publishHubEvent(HubEventAvro event) {
        return publish(
                properties.topics().hubs(),
                event.getHubId(),
                event.getTimestamp().toEpochMilli(),
                event
        );
    }

    private CompletableFuture<RecordMetadata> publish(String topic, String key, long timestamp, SpecificRecord event) {
        ProducerRecord<String, SpecificRecord> record = new ProducerRecord<>(
                topic,
                null,
                timestamp,
                key,
                event
        );

        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();

        try {
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error(
                            "Ошибка отправки события в Kafka. Топик: {}, ключ: {}",
                            topic,
                            key,
                            exception
                    );

                    future.completeExceptionally(exception);
                } else {
                    future.complete(metadata);
                }
            });
        } catch (RuntimeException e) {
            log.error(
                    "Не удалось отправить событие. Топик: {}, ключ: {}",
                    topic,
                    key,
                    e
            );

            future.completeExceptionally(e);
        }

        return future;
    }
}