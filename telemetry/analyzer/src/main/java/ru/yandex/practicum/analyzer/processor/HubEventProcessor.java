package ru.yandex.practicum.analyzer.processor;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.service.HubService;
import ru.yandex.practicum.kafka.AvroReader;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

@Component
@RequiredArgsConstructor
public class HubEventProcessor {
    private final HubService hubService;

    @KafkaListener(topics = "${topics.hubs}", groupId = "${groups.hubs}")
    public void process(byte[] bytes) {
        hubService.handle(AvroReader.read(bytes, HubEventAvro.class));
    }
}
