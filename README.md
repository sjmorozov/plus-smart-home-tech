# Collector

Collector принимает события умного дома по gRPC и записывает данные в Kafka в формате Avro.

| Запрос | Топик Kafka |
| --- | --- |
| `CollectSensorEvent` | `telemetry.sensors.v1` |
| `CollectHubEvent` | `telemetry.hubs.v1` |

Collector возвращает пустой ответ `Empty` после подтверждения записи Kafka.

Параметры продюсера и имена топиков задаются в [application.yml](telemetry/collector/src/main/resources/application.yml).

## Запуск

Нужны Java 21, Maven и Docker Compose. Collector использует порт gRPC `59091`, Kafka — `9092`.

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
