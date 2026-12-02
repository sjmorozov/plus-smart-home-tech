package ru.yandex.practicum.collector.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.Map;

@Validated
@ConfigurationProperties("spring.kafka")
public record CollectorKafkaProperties(
        @NotBlank String bootstrapServers,
        @NotNull @Valid Producer producer,
        @NotNull @Valid Topics topics
) {
    public record Producer(@NotEmpty Map<String, String> properties) {
    }

    public record Topics(@NotBlank String sensors, @NotBlank String hubs) {
    }
}
