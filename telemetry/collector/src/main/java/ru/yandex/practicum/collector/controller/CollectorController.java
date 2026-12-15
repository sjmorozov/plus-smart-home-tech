package ru.yandex.practicum.collector.controller;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.server.service.GrpcService;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InvalidTimestampException;
import org.apache.kafka.common.errors.SerializationException;
import ru.yandex.practicum.collector.kafka.KafkaEventPublisher;
import ru.yandex.practicum.collector.mapper.EventAvroMapper;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

@Slf4j
@RequiredArgsConstructor
@GrpcService
public class CollectorController extends CollectorControllerGrpc.CollectorControllerImplBase {
    private final EventAvroMapper avroMapper;
    private final KafkaEventPublisher publisher;

    @Override
    public void collectSensorEvent(SensorEventProto event, StreamObserver<Empty> response) {
        respondAfterPublication(() -> publisher.publish(avroMapper.toAvro(event)), response);
    }

    @Override
    public void collectHubEvent(HubEventProto event, StreamObserver<Empty> response) {
        respondAfterPublication(() -> publisher.publish(avroMapper.toAvro(event)), response);
    }

    private void respondAfterPublication(Supplier<CompletableFuture<Void>> publish, StreamObserver<Empty> response) {
        CompletableFuture<Void> confirmation;
        try {
            confirmation = publish.get();
        } catch (RuntimeException error) {
            response.onError(grpcError(error));
            return;
        }
        confirmation.whenComplete((unused, error) -> {
            if (error != null) {
                response.onError(grpcError(error));
            } else {
                response.onNext(Empty.getDefaultInstance());
                response.onCompleted();
            }
        });
    }

    private RuntimeException grpcError(Throwable error) {
        if (error instanceof IllegalArgumentException || error instanceof InvalidTimestampException) {
            return Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException();
        }
        log.warn("Не удалось обработать событие", error);
        Status status = switch (error) {
            case SerializationException ignored -> Status.INTERNAL;
            case KafkaException ignored -> Status.UNAVAILABLE;
            default -> Status.INTERNAL;
        };
        return status.withDescription("Не удалось опубликовать событие в Kafka").asRuntimeException();
    }
}
