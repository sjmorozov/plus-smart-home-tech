package ru.yandex.practicum.analyzer.service;

import ru.yandex.practicum.analyzer.model.*;
import ru.yandex.practicum.analyzer.repository.*;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Service
@RequiredArgsConstructor
public class HubService {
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
                .orElseGet(() -> scenarios.save(new Scenario(hub, event.getName())));
        clearRules(scenario);
        for (var rule : event.getConditions()) {
            Integer value = switch (rule.getValue()) {
                case Boolean flag -> flag ? 1 : 0;
                case Integer number -> number;
                case null -> null;
                default -> throw new IllegalArgumentException("Неизвестный тип условия");
            };
            var condition = conditions.save(new Condition(null, rule.getType(), rule.getOperation(), value));
            scenario.getConditions().add(new ScenarioCondition(rule.getSensorId(), condition));
        }
        for (var command : event.getActions()) {
            var action = actions.save(new Action(null, command.getType(), command.getValue()));
            scenario.getActions().add(new ScenarioAction(command.getSensorId(), action));
        }
    }

    private void removeSensor(Sensor sensor) {
        // Удаление одного условия могло бы запустить сценарий по неполному набору показаний.
        scenarios.findUsingSensor(sensor.getId()).forEach(this::removeScenario);
        sensors.delete(sensor);
    }

    private void removeScenario(Scenario scenario) {
        clearRules(scenario);
        scenarios.delete(scenario);
    }

    private void clearRules(Scenario scenario) {
        var oldConditions = scenario.getConditions().stream().map(ScenarioCondition::getCondition).toList();
        var oldActions = scenario.getActions().stream().map(ScenarioAction::getAction).toList();
        scenario.getConditions().clear();
        scenario.getActions().clear();
        scenarios.flush();
        conditions.deleteAll(oldConditions);
        actions.deleteAll(oldActions);
    }
}
