package ru.yandex.practicum.analyzer.config;


import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Map;

@ConfigurationProperties("analyzer")
public record AnalyzerSettings(Map<String, String> kafka, Source hubs, Source snapshots) {
    public record Source(String topic, String group) {
    }
}
