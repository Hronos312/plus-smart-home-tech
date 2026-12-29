package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.kafka.KafkaEventPublisher;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
public class CollectorService {

    private final SensorEventMapper sensorEventMapper;
    private final HubEventMapper hubEventMapper;
    private final KafkaEventPublisher publisher;

    public CompletableFuture<Void> collectSensorEvent(SensorEventProto event) {
        SensorEventAvro avroEvent = sensorEventMapper.toAvro(event);

        return publisher.publishSensorEvent(avroEvent).thenApply(metadata -> null);
    }

    public CompletableFuture<Void> collectHubEvent(HubEventProto event) {
        HubEventAvro avroEvent = hubEventMapper.toAvro(event);

        return publisher.publishHubEvent(avroEvent).thenApply(metadata -> null);
    }
}