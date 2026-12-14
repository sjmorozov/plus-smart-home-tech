package ru.yandex.practicum.analyzer;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Service
@RequiredArgsConstructor
public class HubService {
    private final JdbcTemplate jdbc;
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;

    @Transactional
    public void handle(HubEventAvro event) {
        String hub = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro device -> {
                if (!sensors.existsById(device.getId())) {
                    sensors.save(new Sensor(device.getId(), hub));
                }
            }
            case DeviceRemovedEventAvro device -> sensors.findById(device.getId())
                    .filter(sensor -> sensor.getHubId().equals(hub))
                    .ifPresent(this::removeSensor);
            case ScenarioAddedEventAvro scenario -> saveScenario(hub, scenario);
            case ScenarioRemovedEventAvro scenario -> scenarios.findByHubIdAndName(hub, scenario.getName())
                    .ifPresent(this::removeScenario);
            default -> throw new IllegalArgumentException("Неизвестное событие хаба");
        }
    }

    private void saveScenario(String hub, ScenarioAddedEventAvro event) {
        Scenario scenario = scenarios.findByHubIdAndName(hub, event.getName())
                .orElseGet(() -> scenarios.save(new Scenario(null, hub, event.getName())));
        clearRules(scenario.getId());
        for (var rule : event.getConditions()) {
            Integer value = switch (rule.getValue()) {
                case Boolean flag -> flag ? 1 : 0;
                case Integer number -> number;
                case null -> null;
                default -> throw new IllegalArgumentException("Неизвестный тип условия");
            };
            var condition = conditions.save(new Condition(null, rule.getType(), rule.getOperation(), value));
            jdbc.update("insert into scenario_conditions (scenario_id, sensor_id, condition_id) values (?, ?, ?)",
                    scenario.getId(), rule.getSensorId(), condition.getId());
        }
        for (var command : event.getActions()) {
            var action = actions.save(new Action(null, command.getType(), command.getValue()));
            jdbc.update("insert into scenario_actions (scenario_id, sensor_id, action_id) values (?, ?, ?)",
                    scenario.getId(), command.getSensorId(), action.getId());
        }
    }

    private void removeSensor(Sensor sensor) {
        // Удаление одного условия могло бы запустить сценарий по неполному набору показаний.
        var ids = jdbc.queryForList("""
                select scenario_id from scenario_conditions where sensor_id = ?
                union select scenario_id from scenario_actions where sensor_id = ?
                """, Long.class, sensor.getId(), sensor.getId());
        scenarios.findAllById(ids).forEach(this::removeScenario);
        sensors.delete(sensor);
    }

    private void removeScenario(Scenario scenario) {
        clearRules(scenario.getId());
        scenarios.delete(scenario);
    }

    private void clearRules(Long id) {
        jdbc.update("""
                with removed as (delete from scenario_conditions where scenario_id = ? returning condition_id)
                delete from conditions where id in (select condition_id from removed)
                """, id);
        jdbc.update("""
                with removed as (delete from scenario_actions where scenario_id = ? returning action_id)
                delete from actions where id in (select action_id from removed)
                """, id);
    }
}
