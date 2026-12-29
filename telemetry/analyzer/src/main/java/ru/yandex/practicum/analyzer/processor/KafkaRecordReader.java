package ru.yandex.practicum.analyzer.processor;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import ru.yandex.practicum.kafka.AvroReader;

import java.util.Optional;

@Slf4j
final class KafkaRecordReader {
    private KafkaRecordReader() {
    }

    static <T extends SpecificRecord> Optional<T> read(ConsumerRecord<String, byte[]> record, Class<T> type) {
        try {
            return Optional.of(AvroReader.read(record.value(), type));
        } catch (IllegalArgumentException e) {
            log.warn("Пропускаем повреждённое сообщение Avro. topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), e);
            return Optional.empty();
        }
    }
}
