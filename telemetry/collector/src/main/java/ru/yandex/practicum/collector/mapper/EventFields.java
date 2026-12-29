package ru.yandex.practicum.collector.mapper;

import com.google.protobuf.Timestamp;

import java.time.Instant;

final class EventFields {
    private EventFields() {
    }

    static String required(String value, String field) {
        if (value.isBlank()) {
            throw new IllegalArgumentException("Не заполнено поле " + field);
        }
        return value;
    }

    static Instant timestamp(boolean present, Timestamp value) {
        // Kafka ProducerRecord не принимает отрицательные метки времени.
        if (!present || value.getSeconds() < 0 || value.getSeconds() > 253402300799L
                || value.getNanos() < 0 || value.getNanos() >= 1_000_000_000) {
            throw new IllegalArgumentException("Отсутствует или некорректно время события");
        }
        return Instant.ofEpochSecond(value.getSeconds(), value.getNanos());
    }
}
