package ru.yandex.practicum.telemetry.analyzer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import ru.yandex.practicum.telemetry.analyzer.service.AnalyzerRuntime;

@SpringBootApplication
@ConfigurationPropertiesScan
public class Analyzer {
    public static void main(String[] args) {
        try (var context = SpringApplication.run(Analyzer.class, args)) {
            context.getBean(AnalyzerRuntime.class).run();
        }
    }
}
