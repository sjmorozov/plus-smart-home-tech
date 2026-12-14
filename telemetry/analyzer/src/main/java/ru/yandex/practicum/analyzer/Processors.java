package ru.yandex.practicum.analyzer;

import io.grpc.Status;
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
        while (!stopping) {
            try {
                router.withDeadlineAfter(5, TimeUnit.SECONDS).handleDeviceAction(command);
                return;
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.UNAVAILABLE) {
                    throw e;
                }
                log.warn("Hub Router недоступен, повторяем отправку через секунду");
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        }
    }

    private <T> void consume(AnalyzerSettings.Source source, Deserializer<T> reader, Consumer<T> handler) {
        var config = new HashMap<String, Object>(settings.kafka());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, source.group());
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), reader)) {
            consumer.subscribe(List.of(source.topic()));
            while (!stopping) {
                for (var record : consumer.poll(Duration.ofMillis(300))) {
                    if (stopping) {
                        return;
                    }
                    handler.accept(record.value());
                    if (stopping) {
                        return;
                    }
                    var partition = new TopicPartition(record.topic(), record.partition());
                    consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
                }
            }
        } catch (RuntimeException e) {
            failure = e;
            stopping = true;
        }
    }
}
