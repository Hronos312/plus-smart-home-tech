package ru.yandex.practicum.analyzer.config;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties.AckMode;

@Configuration
@RequiredArgsConstructor
public class KafkaListenerConfig {
    private final ConcurrentKafkaListenerContainerFactoryConfigurer configurer;
    private final ConsumerFactory<Object, Object> consumerFactory;

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> hubEventListenerFactory(
            @Value("${ack-mode.hubs}") AckMode ackMode) {
        return createFactory(ackMode);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> snapshotListenerFactory(
            @Value("${ack-mode.snapshots}") AckMode ackMode) {
        return createFactory(ackMode);
    }

    private ConcurrentKafkaListenerContainerFactory<Object, Object> createFactory(AckMode ackMode) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        factory.getContainerProperties().setAckMode(ackMode);
        return factory;
    }
}
