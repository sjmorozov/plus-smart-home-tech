package ru.yandex.practicum.analyzer;

import com.google.protobuf.Timestamp;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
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
    private final JdbcTemplate jdbc;

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public List<DeviceActionRequest> evaluate(SensorsSnapshotAvro snapshot) {
        var result = new ArrayList<DeviceActionRequest>();
        for (Scenario scenario : scenarios.findByHubId(snapshot.getHubId())) {
            var rules = jdbc.query("""
                    select sc.sensor_id, c.type, c.operation, c.value
                    from scenario_conditions sc join conditions c on c.id = sc.condition_id
                    where sc.scenario_id = ?
                    """, (row, index) -> new Rule(row.getString("sensor_id"),
                    ConditionTypeAvro.valueOf(row.getString("type")),
                    ConditionOperationAvro.valueOf(row.getString("operation")),
                    row.getObject("value", Integer.class)), scenario.getId());
            if (rules.isEmpty() || !rules.stream().allMatch(rule -> rule.matches(snapshot))) {
                continue;
            }
            var time = snapshot.getTimestamp();
            var timestamp = Timestamp.newBuilder().setSeconds(time.getEpochSecond()).setNanos(time.getNano());
            result.addAll(jdbc.query("""
                    select sa.sensor_id, a.type, a.value
                    from scenario_actions sa join actions a on a.id = sa.action_id
                    where sa.scenario_id = ? order by a.id
                    """, (row, index) -> {
                var action = DeviceActionProto.newBuilder().setSensorId(row.getString("sensor_id"))
                        .setType(ActionTypeProto.valueOf(row.getString("type")));
                Integer value = row.getObject("value", Integer.class);
                if (value != null) {
                    action.setValue(value);
                }
                return DeviceActionRequest.newBuilder().setHubId(snapshot.getHubId())
                        .setScenarioName(scenario.getName()).setTimestamp(timestamp).setAction(action).build();
            }, scenario.getId()));
        }
        return result;
    }

    private record Rule(String sensor, ConditionTypeAvro type, ConditionOperationAvro operation, Integer target) {
        boolean matches(SensorsSnapshotAvro snapshot) {
            var state = snapshot.getSensorsState().get(sensor);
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
}
