package ru.yandex.practicum.collector.dto;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = SensorEvent.ClimateSensorEvent.class, name = "CLIMATE_SENSOR_EVENT"),
        @JsonSubTypes.Type(value = SensorEvent.LightSensorEvent.class, name = "LIGHT_SENSOR_EVENT"),
        @JsonSubTypes.Type(value = SensorEvent.MotionSensorEvent.class, name = "MOTION_SENSOR_EVENT"),
        @JsonSubTypes.Type(value = SensorEvent.SwitchSensorEvent.class, name = "SWITCH_SENSOR_EVENT"),
        @JsonSubTypes.Type(value = SensorEvent.TemperatureSensorEvent.class, name = "TEMPERATURE_SENSOR_EVENT")
})
public sealed interface SensorEvent {
    String id();

    String hubId();

    Instant timestamp();

    record ClimateSensorEvent(
            @NotBlank String id,
            @NotBlank String hubId,
            Instant timestamp,
            @NotNull Integer temperatureC,
            @NotNull Integer humidity,
            @NotNull Integer co2Level
    ) implements SensorEvent {
        public ClimateSensorEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }

    record LightSensorEvent(
            @NotBlank String id,
            @NotBlank String hubId,
            Instant timestamp,
            @NotNull Integer linkQuality,
            @NotNull Integer luminosity
    ) implements SensorEvent {
        public LightSensorEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }

    record MotionSensorEvent(
            @NotBlank String id,
            @NotBlank String hubId,
            Instant timestamp,
            @NotNull Integer linkQuality,
            @NotNull Boolean motion,
            @NotNull Integer voltage
    ) implements SensorEvent {
        public MotionSensorEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }

    record SwitchSensorEvent(
            @NotBlank String id,
            @NotBlank String hubId,
            Instant timestamp,
            @NotNull Boolean state
    ) implements SensorEvent {
        public SwitchSensorEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }

    record TemperatureSensorEvent(
            @NotBlank String id,
            @NotBlank String hubId,
            Instant timestamp,
            @NotNull Integer temperatureC,
            @NotNull Integer temperatureF
    ) implements SensorEvent {
        public TemperatureSensorEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }
}
