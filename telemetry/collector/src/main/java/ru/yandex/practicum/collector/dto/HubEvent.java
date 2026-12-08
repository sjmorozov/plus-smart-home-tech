package ru.yandex.practicum.collector.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.List;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = HubEvent.DeviceAddedEvent.class, name = "DEVICE_ADDED"),
        @JsonSubTypes.Type(value = HubEvent.DeviceRemovedEvent.class, name = "DEVICE_REMOVED"),
        @JsonSubTypes.Type(value = HubEvent.ScenarioAddedEvent.class, name = "SCENARIO_ADDED"),
        @JsonSubTypes.Type(value = HubEvent.ScenarioRemovedEvent.class, name = "SCENARIO_REMOVED")
})
public sealed interface HubEvent {
    String hubId();

    Instant timestamp();

    record DeviceAddedEvent(
            @NotBlank String hubId,
            Instant timestamp,
            @NotBlank String id,
            @NotNull DeviceType deviceType
    ) implements HubEvent {
        public DeviceAddedEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }

    record DeviceRemovedEvent(
            @NotBlank String hubId,
            Instant timestamp,
            @NotBlank String id
    ) implements HubEvent {
        public DeviceRemovedEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }

    record ScenarioAddedEvent(
            @NotBlank String hubId,
            Instant timestamp,
            @NotBlank String name,
            @NotNull List<@NotNull @Valid ScenarioCondition> conditions,
            @NotNull List<@NotNull @Valid DeviceAction> actions
    ) implements HubEvent {
        public ScenarioAddedEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }

    record ScenarioRemovedEvent(
            @NotBlank String hubId,
            Instant timestamp,
            @NotBlank String name
    ) implements HubEvent {
        public ScenarioRemovedEvent {
            if (timestamp == null) {
                timestamp = Instant.now();
            }
        }
    }

    record ScenarioCondition(
            @NotBlank String sensorId,
            @NotNull ConditionType type,
            @NotNull ConditionOperation operation,
            Object value
    ) {
        @JsonIgnore
        @AssertTrue(message = "Значение условия должно быть целым числом, логическим значением или null")
        public boolean isValidValue() {
            return value == null || value instanceof Integer || value instanceof Boolean;
        }
    }

    record DeviceAction(
            @NotBlank String sensorId,
            @NotNull ActionType type,
            Integer value
    ) {
    }

    enum DeviceType {
        MOTION_SENSOR, TEMPERATURE_SENSOR, LIGHT_SENSOR, CLIMATE_SENSOR, SWITCH_SENSOR
    }

    enum ConditionType {
        MOTION, LUMINOSITY, SWITCH, TEMPERATURE, CO2LEVEL, HUMIDITY
    }

    enum ConditionOperation {
        EQUALS, GREATER_THAN, LOWER_THAN
    }

    enum ActionType {
        ACTIVATE, DEACTIVATE, INVERSE, SET_VALUE
    }
}
