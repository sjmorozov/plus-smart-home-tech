package ru.yandex.practicum.collector.kafka;

import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InvalidTimestampException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.config.CollectorKafkaProperties;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Component
@RequiredArgsConstructor
public class KafkaEventPublisher {
    private static final Instant MAX_KAFKA_TIMESTAMP = Instant.ofEpochMilli(Long.MAX_VALUE);

    private final Producer<String, SpecificRecordBase> producer;
    private final CollectorKafkaProperties settings;

    public CompletableFuture<Void> publish(SensorEventAvro event) {
        return publish(settings.topics().sensors(), event.getHubId(), event.getTimestamp(), event);
    }

    public CompletableFuture<Void> publish(HubEventAvro event) {
        return publish(settings.topics().hubs(), event.getHubId(), event.getTimestamp(), event);
    }

    private CompletableFuture<Void> publish(String topic, String key, Instant timestamp, SpecificRecordBase event) {
        if (timestamp.isBefore(Instant.EPOCH) || timestamp.isAfter(MAX_KAFKA_TIMESTAMP)) {
            return CompletableFuture.failedFuture(new InvalidTimestampException("Время события вне диапазона Kafka"));
        }

        CompletableFuture<Void> confirmation = new CompletableFuture<>();
        try {
            producer.send(new ProducerRecord<>(topic, null, timestamp.toEpochMilli(), key, event), (metadata, error) -> {
                if (error == null) {
                    confirmation.complete(null);
                } else {
                    confirmation.completeExceptionally(error);
                }
            });
        } catch (KafkaException e) {
            confirmation.completeExceptionally(e);
        }
        return confirmation;
    }
}
