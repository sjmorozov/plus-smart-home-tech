package ru.yandex.practicum.collector.mapper;

import com.google.protobuf.Timestamp;
import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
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

import java.time.Instant;

@Component
public class EventAvroMapper {
    public SensorEventAvro toAvro(SensorEventProto event) {
        SpecificRecordBase payload = switch (event.getPayloadCase()) {
            case CLIMATE_SENSOR -> {
                var climate = event.getClimateSensor();
                yield ClimateSensorAvro.newBuilder()
                        .setTemperatureC(climate.getTemperatureC())
                        .setHumidity(climate.getHumidity())
                        .setCo2Level(climate.getCo2Level())
                        .build();
            }
            case LIGHT_SENSOR -> {
                var light = event.getLightSensor();
                yield new LightSensorAvro(light.getLinkQuality(), light.getLuminosity());
            }
            case MOTION_SENSOR -> {
                var motion = event.getMotionSensor();
                yield new MotionSensorAvro(motion.getLinkQuality(), motion.getMotion(), motion.getVoltage());
            }
            case SWITCH_SENSOR -> new SwitchSensorAvro(event.getSwitchSensor().getState());
            case TEMPERATURE_SENSOR -> {
                var temperature = event.getTemperatureSensor();
                yield new TemperatureSensorAvro(temperature.getTemperatureC(), temperature.getTemperatureF());
            }
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Укажите показания датчика");
        };

        return SensorEventAvro.newBuilder()
                .setId(requireText(event.getId(), "id"))
                .setHubId(requireText(event.getHubId(), "hubId"))
                .setTimestamp(event.hasTimestamp() ? toInstant(event.getTimestamp()) : Instant.now())
                .setPayload(payload)
                .build();
    }

    public HubEventAvro toAvro(HubEventProto event) {
        SpecificRecordBase payload = switch (event.getPayloadCase()) {
            case DEVICE_ADDED -> {
                var device = event.getDeviceAdded();
                yield new DeviceAddedEventAvro(requireText(device.getId(), "id"),
                        DeviceTypeAvro.valueOf(device.getType().name()));
            }
            case DEVICE_REMOVED -> new DeviceRemovedEventAvro(requireText(event.getDeviceRemoved().getId(), "id"));
            case SCENARIO_ADDED -> {
                var scenario = event.getScenarioAdded();
                yield new ScenarioAddedEventAvro(
                        requireText(scenario.getName(), "name"),
                        scenario.getConditionList().stream().map(this::toAvroCondition).toList(),
                        scenario.getActionList().stream().map(this::toAvroAction).toList());
            }
            case SCENARIO_REMOVED ->
                    new ScenarioRemovedEventAvro(requireText(event.getScenarioRemoved().getName(), "name"));
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Укажите событие хаба");
        };

        return new HubEventAvro(requireText(event.getHubId(), "hub_id"),
                event.hasTimestamp() ? toInstant(event.getTimestamp()) : Instant.now(), payload);
    }

    private ScenarioConditionAvro toAvroCondition(ScenarioConditionProto condition) {
        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };
        return new ScenarioConditionAvro(
                requireText(condition.getSensorId(), "sensor_id"),
                ConditionTypeAvro.valueOf(condition.getType().name()),
                ConditionOperationAvro.valueOf(condition.getOperation().name()),
                value);
    }

    private DeviceActionAvro toAvroAction(DeviceActionProto action) {
        return new DeviceActionAvro(
                requireText(action.getSensorId(), "sensor_id"),
                ActionTypeAvro.valueOf(action.getType().name()),
                action.hasValue() ? action.getValue() : null);
    }

    private String requireText(String value, String field) {
        if (value.isBlank()) {
            throw new IllegalArgumentException("Укажите " + field);
        }
        return value;
    }

    private Instant toInstant(Timestamp timestamp) {
        long seconds = timestamp.getSeconds();
        int nanos = timestamp.getNanos();
        if (seconds < -62_135_596_800L || seconds > 253_402_300_799L || nanos < 0 || nanos >= 1_000_000_000) {
            throw new IllegalArgumentException("Время события вне диапазона Timestamp");
        }
        return Instant.ofEpochSecond(seconds, nanos);
    }
}
