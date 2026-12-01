package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.dto.HubEvent;
import ru.yandex.practicum.collector.dto.SensorEvent;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

@Component
public class EventAvroMapper {
    public SensorEventAvro toAvro(SensorEvent event) {
        SpecificRecordBase payload = switch (event) {
            case SensorEvent.ClimateSensorEvent climate -> ClimateSensorAvro.newBuilder()
                    .setTemperatureC(climate.temperatureC())
                    .setHumidity(climate.humidity())
                    .setCo2Level(climate.co2Level())
                    .build();
            case SensorEvent.LightSensorEvent light -> LightSensorAvro.newBuilder()
                    .setLinkQuality(light.linkQuality())
                    .setLuminosity(light.luminosity())
                    .build();
            case SensorEvent.MotionSensorEvent motion -> MotionSensorAvro.newBuilder()
                    .setLinkQuality(motion.linkQuality())
                    .setMotion(motion.motion())
                    .setVoltage(motion.voltage())
                    .build();
            case SensorEvent.SwitchSensorEvent sensor -> new SwitchSensorAvro(sensor.state());
            case SensorEvent.TemperatureSensorEvent temperature -> TemperatureSensorAvro.newBuilder()
                    .setTemperatureC(temperature.temperatureC())
                    .setTemperatureF(temperature.temperatureF())
                    .build();
        };

        return SensorEventAvro.newBuilder()
                .setId(event.id())
                .setHubId(event.hubId())
                .setTimestamp(event.timestamp())
                .setPayload(payload)
                .build();
    }

    public HubEventAvro toAvro(HubEvent event) {
        SpecificRecordBase payload = switch (event) {
            case HubEvent.DeviceAddedEvent device -> new DeviceAddedEventAvro(
                    device.id(), DeviceTypeAvro.valueOf(device.deviceType().name()));
            case HubEvent.DeviceRemovedEvent device -> new DeviceRemovedEventAvro(device.id());
            case HubEvent.ScenarioAddedEvent scenario -> new ScenarioAddedEventAvro(
                    scenario.name(),
                    scenario.conditions().stream().map(this::toAvroCondition).toList(),
                    scenario.actions().stream().map(this::toAvroAction).toList());
            case HubEvent.ScenarioRemovedEvent scenario -> new ScenarioRemovedEventAvro(scenario.name());
        };

        return new HubEventAvro(event.hubId(), event.timestamp(), payload);
    }

    private ScenarioConditionAvro toAvroCondition(HubEvent.ScenarioCondition condition) {
        return new ScenarioConditionAvro(
                condition.sensorId(),
                ConditionTypeAvro.valueOf(condition.type().name()),
                ConditionOperationAvro.valueOf(condition.operation().name()),
                condition.value());
    }

    private DeviceActionAvro toAvroAction(HubEvent.DeviceAction action) {
        return new DeviceActionAvro(
                action.sensorId(),
                ActionTypeAvro.valueOf(action.type().name()),
                action.value());
    }
}
