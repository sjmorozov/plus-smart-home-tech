package ru.yandex.practicum.collector.controller;

import jakarta.validation.Valid;
import org.apache.kafka.common.errors.SerializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import ru.yandex.practicum.collector.dto.HubEvent;
import ru.yandex.practicum.collector.dto.SensorEvent;
import ru.yandex.practicum.collector.kafka.KafkaEventPublisher;
import ru.yandex.practicum.collector.mapper.EventAvroMapper;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/events")
public class CollectorController {
    private static final Logger log = LoggerFactory.getLogger(CollectorController.class);

    private final EventAvroMapper avroMapper;
    private final KafkaEventPublisher publisher;

    public CollectorController(EventAvroMapper avroMapper, KafkaEventPublisher publisher) {
        this.avroMapper = avroMapper;
        this.publisher = publisher;
    }

    @PostMapping(path = "/sensors", consumes = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<ResponseEntity<Void>> collectSensorEvent(@Valid @RequestBody SensorEvent event) {
        return respondAfterPublication(publisher.publish(avroMapper.toAvro(event)));
    }

    @PostMapping(path = "/hubs", consumes = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<ResponseEntity<Void>> collectHubEvent(@Valid @RequestBody HubEvent event) {
        return respondAfterPublication(publisher.publish(avroMapper.toAvro(event)));
    }

    private CompletableFuture<ResponseEntity<Void>> respondAfterPublication(CompletableFuture<Void> confirmation) {
        return confirmation.handle((unused, error) -> {
            if (error != null) {
                log.warn("Не удалось опубликовать событие в Kafka", error);
                HttpStatus status = error instanceof SerializationException
                        ? HttpStatus.INTERNAL_SERVER_ERROR
                        : HttpStatus.SERVICE_UNAVAILABLE;
                throw new ResponseStatusException(status, "Не удалось опубликовать событие в Kafka", error);
            }
            return ResponseEntity.noContent().build();
        });
    }
}
