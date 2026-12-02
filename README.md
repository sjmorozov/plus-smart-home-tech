# Collector

Collector принимает события умного дома по HTTP, проверяет JSON и записывает данные в Kafka в формате Avro.

| Запрос | Топик Kafka |
| --- | --- |
| `POST /events/sensors` | `telemetry.sensors.v1` |
| `POST /events/hubs` | `telemetry.hubs.v1` |

Ответ `204 No Content` означает, что Kafka подтвердила запись.

Параметры продюсера и имена топиков задаются в [application.yml](telemetry/collector/src/main/resources/application.yml).

## Запуск

Нужны Java 21, Maven и Docker Compose. Collector использует порт `8080`, Kafka — `9092`.

Выполни команды из корня репозитория.

```powershell
docker compose up -d kafka
mvn -pl telemetry/collector -am package
docker compose run --rm kafka-init-topics
java -jar telemetry/collector/target/collector-1.0-SNAPSHOT.jar
```

## Проверка

Оставь Collector запущенным. Открой второй терминал в корне репозитория и выполни команды.

```powershell
cd hub-router
.\run-tests.bat
```

В Linux и macOS используй `bash run-tests.sh` из папки `hub-router`. Hub Router отправит тестовые события и сверит сообщения в Kafka.
