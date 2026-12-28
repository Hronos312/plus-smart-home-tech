package ru.yandex.practicum.collector.controller;

import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.collector.config.KafkaProperties;
import ru.yandex.practicum.kafka.AvroSerializer;
import ru.yandex.practicum.collector.kafka.KafkaEventPublisher;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.service.CollectorService;
import ru.yandex.practicum.grpc.telemetry.event.DeviceRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SwitchSensorProto;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class EventControllerTest {
    private final MockProducer<String, SpecificRecord> producer =
            new MockProducer<>(false, new StringSerializer(), new AvroSerializer());
    private final KafkaProperties config = new KafkaProperties("localhost:9092",
            new KafkaProperties.Topics("telemetry.sensors.v1", "telemetry.hubs.v1"));
    private final EventController controller = new EventController(new CollectorService(
            new SensorEventMapper(), new HubEventMapper(), new KafkaEventPublisher(producer, config)));
    private final List<String> callbacks = new ArrayList<>();
    private final StreamObserver<Empty> observer = new StreamObserver<>() {
        @Override
        public void onNext(Empty value) {
            callbacks.add("reply");
        }

        @Override
        public void onError(Throwable error) {
            callbacks.add(Status.fromThrowable(error).getCode().name());
        }

        @Override
        public void onCompleted() {
            callbacks.add("completed");
        }
    };

    @AfterEach
    void close() {
        producer.close();
    }

    private SensorEventProto sensor() {
        return SensorEventProto.newBuilder().setId("switch-1").setHubId("home")
                .setTimestamp(Timestamp.newBuilder().setSeconds(10))
                .setSwitchSensor(SwitchSensorProto.getDefaultInstance()).build();
    }

    @Test
    void waitsForKafkaAcknowledgement() {
        controller.collectSensorEvent(sensor(), observer);
        assertTrue(callbacks.isEmpty());
        var record = producer.history().getFirst();
        assertEquals("home", record.key());
        assertEquals("telemetry.sensors.v1", record.topic());
        assertEquals(10000L, record.timestamp().longValue());
        assertTrue(producer.completeNext());
        assertEquals(List.of("reply", "completed"), callbacks);
    }

    @Test
    void publishesHubEventToItsOwnTopic() {
        var request = HubEventProto.newBuilder().setHubId("home").setTimestamp(Timestamp.getDefaultInstance())
                .setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId("lamp")).build();
        controller.collectHubEvent(request, observer);
        assertTrue(callbacks.isEmpty());
        assertEquals("telemetry.hubs.v1", producer.history().getFirst().topic());
        assertTrue(producer.completeNext());
        assertEquals(List.of("reply", "completed"), callbacks);
    }

    @Test
    void returnsOnlyErrorWhenPublicationFails() {
        controller.collectSensorEvent(sensor(), observer);
        assertTrue(producer.errorNext(new KafkaException("Test failure")));
        assertEquals(List.of("INTERNAL"), callbacks);
    }

    @Test
    void rejectsMissingPayloadBeforeSending() {
        controller.collectSensorEvent(sensor().toBuilder().clearPayload().build(), observer);
        assertEquals(List.of("INVALID_ARGUMENT"), callbacks);
        assertTrue(producer.history().isEmpty());
    }
}
