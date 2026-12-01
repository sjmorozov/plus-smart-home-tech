package ru.yandex.practicum.collector.kafka;

import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.concurrent.CompletableFuture;

@Component
public class KafkaEventPublisher {
    private static final String SENSORS_TOPIC = "telemetry.sensors.v1";
    private static final String HUBS_TOPIC = "telemetry.hubs.v1";

    private final Producer<String, SpecificRecordBase> producer;

    public KafkaEventPublisher(Producer<String, SpecificRecordBase> producer) {
        this.producer = producer;
    }

    public CompletableFuture<Void> publish(SensorEventAvro event) {
        return publish(SENSORS_TOPIC, event.getHubId(), event);
    }

    public CompletableFuture<Void> publish(HubEventAvro event) {
        return publish(HUBS_TOPIC, event.getHubId(), event);
    }

    private CompletableFuture<Void> publish(String topic, String key, SpecificRecordBase event) {
        CompletableFuture<Void> confirmation = new CompletableFuture<>();
        try {
            producer.send(new ProducerRecord<>(topic, key, event), (metadata, error) -> {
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
