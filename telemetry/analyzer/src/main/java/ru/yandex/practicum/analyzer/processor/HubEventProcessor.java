package ru.yandex.practicum.analyzer.processor;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.service.HubService;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

@Component
@RequiredArgsConstructor
public class HubEventProcessor {
    private final HubService hubService;

    @KafkaListener(topics = "${topics.hubs}", groupId = "${groups.hubs}",
            containerFactory = "hubEventListenerFactory")
    public void process(ConsumerRecord<String, byte[]> record) {
        KafkaRecordReader.read(record, HubEventAvro.class).ifPresent(hubService::handle);
    }
}
