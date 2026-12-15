package ru.yandex.practicum.analyzer.service;

import ru.yandex.practicum.analyzer.model.*;
import ru.yandex.practicum.analyzer.repository.*;

import com.google.protobuf.Timestamp;
import lombok.RequiredArgsConstructor;
import java.util.Comparator;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.ArrayList;
import java.util.List;

@Service
@RequiredArgsConstructor
public class ScenarioEvaluator {
    private final ScenarioRepository scenarios;

    @Transactional(readOnly = true)
    public List<DeviceActionRequest> evaluate(SensorsSnapshotAvro snapshot) {
        var result = new ArrayList<DeviceActionRequest>();
        // Две выборки в одном контексте JPA заполняют обе коллекции без их декартова произведения.
        var available = scenarios.findWithConditions(snapshot.getHubId());
        scenarios.findWithActions(snapshot.getHubId());
        for (Scenario scenario : available) {
            if (scenario.getConditions().isEmpty() || !scenario.getConditions().stream()
                    .allMatch(link -> matches(snapshot, link))) {
                continue;
            }
            var time = snapshot.getTimestamp();
            var timestamp = Timestamp.newBuilder().setSeconds(time.getEpochSecond()).setNanos(time.getNano());
            var ordered = scenario.getActions().stream()
                    .sorted(Comparator.comparing(link -> link.getAction().getId())).toList();
            for (var link : ordered) {
                var command = link.getAction();
                var action = DeviceActionProto.newBuilder().setSensorId(link.getSensorId())
                        .setType(ActionTypeProto.valueOf(command.getType().name()));
                if (command.getValue() != null) {
                    action.setValue(command.getValue());
                }
                result.add(DeviceActionRequest.newBuilder().setHubId(snapshot.getHubId())
                        .setScenarioName(scenario.getName()).setTimestamp(timestamp).setAction(action).build());
            }
        }
        return result;
    }

    private boolean matches(SensorsSnapshotAvro snapshot, ScenarioCondition link) {
        var condition = link.getCondition();
        var type = condition.getType();
        var operation = condition.getOperation();
        var target = condition.getValue();
        var state = snapshot.getSensorsState().get(link.getSensorId());
        if (state == null || target == null) {
            return false;
        }
        Integer reading = switch (state.getData()) {
            case MotionSensorAvro motion when type == ConditionTypeAvro.MOTION -> motion.getMotion() ? 1 : 0;
            case SwitchSensorAvro device when type == ConditionTypeAvro.SWITCH -> device.getState() ? 1 : 0;
            case LightSensorAvro light when type == ConditionTypeAvro.LUMINOSITY -> light.getLuminosity();
            case TemperatureSensorAvro temp when type == ConditionTypeAvro.TEMPERATURE -> temp.getTemperatureC();
            case ClimateSensorAvro climate -> switch (type) {
                case TEMPERATURE -> climate.getTemperatureC();
                case CO2LEVEL -> climate.getCo2Level();
                case HUMIDITY -> climate.getHumidity();
                default -> null;
            };
            default -> null;
        };
        return reading != null && switch (operation) {
            case EQUALS -> reading.equals(target);
            case GREATER_THAN -> reading > target;
            case LOWER_THAN -> reading < target;
        };
    }
}
