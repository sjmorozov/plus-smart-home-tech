package ru.yandex.practicum.aggregator;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("aggregator.kafka")
public record AggregatorKafkaProperties(
        String bootstrapServers,
        String groupId,
        String sensorsTopic,
        String snapshotsTopic
) {
}
