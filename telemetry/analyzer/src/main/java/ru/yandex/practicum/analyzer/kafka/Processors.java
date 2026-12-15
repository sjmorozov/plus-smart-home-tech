package ru.yandex.practicum.analyzer.kafka;

import ru.yandex.practicum.analyzer.config.AnalyzerSettings;
import ru.yandex.practicum.analyzer.service.HubService;
import ru.yandex.practicum.analyzer.service.ScenarioEvaluator;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import java.util.Collection;
import io.grpc.StatusRuntimeException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;
import ru.yandex.practicum.kafka.serialization.HubEventDeserializer;
import ru.yandex.practicum.kafka.serialization.SensorsSnapshotDeserializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Slf4j
@Component
@RequiredArgsConstructor
public class Processors implements ApplicationRunner {
    private final AnalyzerSettings settings;
    private final HubService hubs;
    private final ScenarioEvaluator evaluator;

    @GrpcClient("hub-router")
    private HubRouterControllerBlockingStub router;

    private volatile boolean stopping;
    private volatile RuntimeException failure;

    @Override
    public void run(ApplicationArguments args) throws InterruptedException {
        Thread events = new Thread(() -> consume(settings.hubs(), new HubEventDeserializer(), hubs::handle),
                "hub-events");
        Thread snapshots = new Thread(() -> consume(settings.snapshots(), new SensorsSnapshotDeserializer(),
                snapshot -> evaluator.evaluate(snapshot).forEach(this::send)), "snapshots");
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopping = true;
            try {
                events.join();
                snapshots.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        events.start();
        snapshots.start();
        events.join();
        snapshots.join();
        if (failure != null) {
            throw failure;
        }
    }

    private void send(DeviceActionRequest command) {
        try {
            router.withDeadlineAfter(5, TimeUnit.SECONDS).handleDeviceAction(command);
        } catch (StatusRuntimeException e) {
            log.error("Ошибка команды для хаба {}, сценарий {}, устройство {}",
                    command.getHubId(), command.getScenarioName(), command.getAction().getSensorId(), e);
        }
    }

    private <T> void consume(AnalyzerSettings.Source source, Deserializer<T> reader, Consumer<T> handler) {
        var config = new HashMap<String, Object>(settings.kafka());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, source.group());
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), reader)) {
            var pending = new HashMap<TopicPartition, OffsetAndMetadata>();
            consumer.subscribe(List.of(source.topic()), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    if (!pending.isEmpty()) {
                        consumer.commitSync(pending);
                    }
                    pending.keySet().removeAll(partitions);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    pending.keySet().removeAll(partitions);
                }
            });
            try {
                while (!stopping) {
                    var records = consumer.poll(Duration.ofMillis(300));
                    if (records.isEmpty()) {
                        continue;
                    }
                    for (var record : records) {
                        if (stopping) {
                            return;
                        }
                        handler.accept(record.value());
                        pending.put(new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1));
                    }
                    consumer.commitAsync(Map.copyOf(pending), (offsets, error) -> {
                        if (error != null) {
                            log.warn("Не удалось сохранить офсеты {}", offsets, error);
                        }
                    });
                }
            } finally {
                if (!pending.isEmpty()) {
                    consumer.commitSync(pending);
                    pending.clear();
                }
            }
        } catch (RuntimeException e) {
            failure = e;
            stopping = true;
        }
    }
}
