package ru.yandex.practicum.aggregator;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

@Component
public class SnapshotAggregator {
    private final Map<String, Map<String, SensorStateAvro>> hubs = new HashMap<>();

    public Optional<SensorsSnapshotAvro> updateState(SensorEventAvro event) {
        var sensors = hubs.computeIfAbsent(event.getHubId(), hubId -> new HashMap<>());
        var previous = sensors.get(event.getId());
        if (previous != null && event.getTimestamp().isBefore(previous.getTimestamp())) {
            return Optional.empty();
        }

        sensors.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        if (previous != null && Objects.equals(previous.getData(), event.getPayload())) {
            return Optional.empty();
        }
        return Optional.of(new SensorsSnapshotAvro(event.getHubId(), event.getTimestamp(), Map.copyOf(sensors)));
    }
}
