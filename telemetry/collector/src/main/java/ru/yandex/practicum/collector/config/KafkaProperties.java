package ru.yandex.practicum.collector.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "collector.kafka")
public record KafkaProperties(String bootstrapServers, Topics topics) {
    public record Topics(String sensors, String hubs) {
    }
}