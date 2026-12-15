package ru.yandex.practicum.aggregator;

import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.serialization.AvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.Future;
import org.apache.kafka.clients.producer.RecordMetadata;
import ru.yandex.practicum.kafka.serialization.SensorEventDeserializer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class AggregationStarter {
    private final AggregatorKafkaProperties settings;
    private final SnapshotAggregator aggregator;

    public AggregationStarter(AggregatorKafkaProperties settings, SnapshotAggregator aggregator) {
        this.settings = settings;
        this.aggregator = aggregator;
    }

    public void start() {
        var stopping = new AtomicBoolean();
        var stopped = new CountDownLatch(1);
        try (var consumer = createConsumer(); var producer = createProducer()) {
            var shutdown = new Thread(() -> {
                stopping.set(true);
                consumer.wakeup();
                try {
                    stopped.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "aggregator-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdown);
            try {
                aggregate(consumer, producer, stopping);
            } catch (WakeupException e) {
                if (!stopping.get()) {
                    throw e;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Обработка показаний прервана", e);
            } catch (ExecutionException e) {
                throw new IllegalStateException("Kafka не подтвердила запись снимка", e.getCause());
            } finally {
                if (!stopping.get()) {
                    Runtime.getRuntime().removeShutdownHook(shutdown);
                }
            }
        } finally {
            stopped.countDown();
        }
    }

    private void aggregate(KafkaConsumer<String, SensorEventAvro> consumer,
                           KafkaProducer<String, SpecificRecordBase> producer,
                           AtomicBoolean stopping) throws InterruptedException, ExecutionException {
        consumer.subscribe(List.of(settings.sensorsTopic()));
        while (!stopping.get()) {
            var records = consumer.poll(Duration.ofSeconds(1));
            var confirmations = new ArrayList<Future<RecordMetadata>>();
            var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (var record : records) {
                if (stopping.get()) {
                    break;
                }

                var snapshot = aggregator.updateState(record.value());
                if (snapshot.isPresent()) {
                    var value = snapshot.get();
                    confirmations.add(producer.send(new ProducerRecord<>(settings.snapshotsTopic(), null,
                            value.getTimestamp().toEpochMilli(), value.getHubId(), value)));
                }

                offsets.put(new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1));
            }
            if (!offsets.isEmpty()) {
                for (var confirmation : confirmations) {
                    confirmation.get();
                }
                commitOffsets(consumer, offsets, stopping);
            }
        }
    }

    private void commitOffsets(KafkaConsumer<String, SensorEventAvro> consumer,
                               Map<TopicPartition, OffsetAndMetadata> offsets, AtomicBoolean stopping) {
        try {
            consumer.commitSync(offsets);
        } catch (WakeupException e) {
            if (!stopping.get()) {
                throw e;
            }
            consumer.commitSync(offsets);
        }
    }

    private KafkaConsumer<String, SensorEventAvro> createConsumer() {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, settings.groupId(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, SensorEventDeserializer.class
        ));
    }

    private KafkaProducer<String, SpecificRecordBase> createProducer() {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers(),
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AvroSerializer.class
        ));
    }
}
