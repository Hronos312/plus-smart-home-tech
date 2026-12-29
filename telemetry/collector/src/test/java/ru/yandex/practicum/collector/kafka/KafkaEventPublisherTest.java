package ru.yandex.practicum.collector.kafka;

import ru.yandex.practicum.kafka.AvroSerializer;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.collector.config.KafkaProperties;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;

class KafkaEventPublisherTest {

    private static final String SENSORS_TOPIC =
            "telemetry.sensors.v1";

    private static final String HUBS_TOPIC =
            "telemetry.hubs.v1";

    private final MockProducer<String, SpecificRecord> producer =
            new MockProducer<>(
                    false,
                    new StringSerializer(),
                    new AvroSerializer()
            );

    private final KafkaProperties properties =
            new KafkaProperties(
                    "localhost:9092",
                    new KafkaProperties.Topics(
                            SENSORS_TOPIC,
                            HUBS_TOPIC
                    )
            );

    private final KafkaEventPublisher publisher =
            new KafkaEventPublisher(producer, properties);

    private final Instant timestamp =
            Instant.parse("2024-08-06T15:11:24.157Z");

    @AfterEach
    void tearDown() {
        producer.close();
    }

    @Test
    void shouldPublishSensorEvent() {
        SensorEventAvro event = new SensorEventAvro(
                "sensor-1",
                "hub-1",
                timestamp,
                new LightSensorAvro(75, 59)
        );

        CompletableFuture<RecordMetadata> future =
                publisher.publishSensorEvent(event);

        assertFalse(future.isDone());

        ProducerRecord<String, SpecificRecord> record =
                producer.history().getFirst();

        assertEquals(SENSORS_TOPIC, record.topic());
        assertEquals("hub-1", record.key());
        assertEquals(timestamp.toEpochMilli(), record.timestamp());
        assertEquals(event, record.value());

        assertTrue(producer.completeNext());

        assertTrue(future.isDone());
        assertFalse(future.isCompletedExceptionally());
        assertEquals(SENSORS_TOPIC, future.join().topic());
    }

    @Test
    void shouldPublishHubEvent() {
        HubEventAvro event = new HubEventAvro(
                "hub-2",
                timestamp,
                new DeviceRemovedEventAvro("sensor-2")
        );

        CompletableFuture<RecordMetadata> future =
                publisher.publishHubEvent(event);

        ProducerRecord<String, SpecificRecord> record =
                producer.history().getFirst();

        assertEquals(HUBS_TOPIC, record.topic());
        assertEquals("hub-2", record.key());
        assertEquals(timestamp.toEpochMilli(), record.timestamp());
        assertEquals(event, record.value());

        assertTrue(producer.completeNext());

        assertEquals(HUBS_TOPIC, future.join().topic());
    }

    @Test
    void shouldHandleSynchronousPublishingError() {
        KafkaException exception = new KafkaException("Продюсер закрыт");
        producer.sendException = exception;
        SensorEventAvro event = new SensorEventAvro(
                "sensor-1", "hub-1", timestamp, new SwitchSensorAvro(true)
        );

        CompletableFuture<RecordMetadata> future = publisher.publishSensorEvent(event);

        assertTrue(future.isCompletedExceptionally());
        CompletionException result = assertThrows(CompletionException.class, future::join);
        assertSame(exception, result.getCause());
    }

    @Test
    void shouldHandlePublishingError() {
        SensorEventAvro event = new SensorEventAvro(
                "sensor-1",
                "hub-1",
                timestamp,
                new SwitchSensorAvro(true)
        );

        CompletableFuture<RecordMetadata> future =
                publisher.publishSensorEvent(event);

        KafkaException exception =
                new KafkaException("Kafka недоступна");

        assertTrue(producer.errorNext(exception));

        CompletionException result = assertThrows(
                CompletionException.class,
                future::join
        );

        assertSame(exception, result.getCause());
        assertTrue(future.isCompletedExceptionally());
    }
}
