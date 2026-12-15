Финальная проверка Collector, спринт 19 — 15 декабря 2026 года, Windows 11.

Проверена рабочая ветка `1-collector-json`. После исправления бинарного контракта температуры модульные тесты, интеграционная проверка и локальный официальный HTTP/JSON-сценарий успешно завершены. Официальный сценарий запускался на отдельных тестовых топиках; стандартные топики проверены отдельно реальными запросами.

1. Выполненные команды и изученные материалы

   Изучены родительский POM, POM-модули telemetry/serialization/avro-schemas/collector, весь основной код и существующие тесты Collector, обе Avro IDL-схемы, `application.yml`, `docker-compose.yml`, Windows BAT-скрипты, настройки и схемы из официального `hub-router.jar`, workflow GitHub Actions.

   Основные команды из корня проекта:

   ```powershell
   git branch --show-current
   git status --short
   git diff --stat
   git diff --cached --stat
   git diff --check
   git diff --cached --check
   java -version
   mvn -version
   mvn clean test -pl telemetry/collector -am
   mvn test -pl telemetry/collector -am
   mvn package -pl telemetry/collector -am -DskipTests
   mvn clean test -pl telemetry/collector -am
   mvn package -pl telemetry/collector -am
   docker version
   docker compose version
   docker ps -a
   docker compose up -d kafka kafka-init-topics
   docker compose ps -a
   docker compose logs --tail 25 kafka-init-topics
   docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
   docker exec kafka kafka-get-offsets --bootstrap-server localhost:9092 --topic telemetry.sensors.v1
   docker exec kafka kafka-get-offsets --bootstrap-server localhost:9092 --topic telemetry.hubs.v1
   docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --topic telemetry.sensors.review.20261215.v1 --partitions 1 --replication-factor 1 --if-not-exists
   docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --topic telemetry.hubs.review.20261215.v1 --partitions 1 --replication-factor 1 --if-not-exists
   docker compose stop kafka
   ```

   Единственный промежуточный `package -DskipTests` использовался для подготовки исходного JAR после успешных 18 тестов. Финальные `clean test` и `package` выполнены с включёнными тестами; обхода ошибок отключением тестов не было.

   Спецификация [OpenAPI](https://code.s3.yandex.net/Java/project19/http-api-spec.json?etag=636f8795094ed0aee7b6adf854eb6fc8) доступна: получена через `curl.exe -L --fail --max-time 30`. Браузерный web-инструмент и первоначальный `Invoke-WebRequest` получить её не смогли. Локальная копия сохранена среди артефактов проверки.

   Для запуска Java использовался полный путь `$env:JAVA_HOME\bin\java.exe`. В PATH команда `java` указывает на Java 8; Maven использует Amazon Corretto 21.0.10. Maven — 3.9.16, Docker Desktop — 4.96.3, Compose — 5.6.1.

   Collector запускался командой:

   ```powershell
   & "$env:JAVA_HOME\bin\java.exe" -jar telemetry/collector/target/collector-1.0-SNAPSHOT.jar --spring.application.admin.enabled=true
   ```

   Дополнительный флаг администратора применялся только для штатного завершения тестового процесса через локальный JMX. Код и постоянная конфигурация приложения для этого не изменялись.

   Временные Java-проверки `TemperatureProbe`, `CollectorIntegrationCheck`, `SchemaFingerprint`, `ShutdownCollector` запускались на JDK 21. Для независимого чтения сообщений использовалась библиотека Avro-схем, извлечённая из официального JAR, вместе с уже существующими зависимостями Collector. Новые Maven-зависимости не добавлялись.

2. Maven-сборка

   | Запуск | Результат | Успешно | Failures / Errors / Skipped |
   | --- | --- | ---: | --- |
   | Исходный `clean test` | BUILD SUCCESS | 18 | 0 / 0 / 0 |
   | После добавления шести тестов контроллера | BUILD SUCCESS | 24 | 0 / 0 / 0 |
   | Финальный `clean test` после исправлений | BUILD SUCCESS | 27 | 0 / 0 / 0 |
   | Финальный `package`, включая тесты | BUILD SUCCESS | 27 | 0 / 0 / 0 |

   Реактор собирал smart-home-tech, telemetry, serialization, avro-schemas и collector. Исполняемый Spring Boot JAR сформирован: `telemetry/collector/target/collector-1.0-SNAPSHOT.jar`.

   Логи ERROR в тестах отправки Kafka являются ожидаемыми: эти тесты специально воспроизводят ошибки продюсера. Предупреждения JVM о динамической загрузке Mockito/Byte Buddy не привели к падению тестов.

3. Состав финальных модульных тестов

   | Класс | Успешно |
   | --- | ---: |
   | EventControllerTest | 6 |
   | AvroSerializerTest | 5 |
   | KafkaEventPublisherTest | 4 |
   | EventMapperTest | 9 |
   | EventDeserializationTest | 3 |
   | Всего | 27 |

   Число 27 складывается из исходных 18, шести тестов контроллера и трёх дополнительных проверок: независимого бинарного контракта температуры, ошибки сериализации и синхронного исключения `Producer.send`.

   Тесты контроллера проверяют начало асинхронной обработки с ещё незавершённым future, получение пустого 200 после завершения отправки, 500 при исключительном завершении для обоих эндпоинтов, валидацию и отсутствие вызова сервиса при неправильном запросе.

4. Интеграционное тестирование

   Docker доступен вне песочницы. Через существующий Compose запущены только `kafka` и `kafka-init-topics`. PostgreSQL Collector не нужен; чужие контейнеры не запускались и не менялись. Инициализатор завершился с кодом 0, создав `telemetry.sensors.v1`, `telemetry.hubs.v1`, `telemetry.snapshots.v1`. Kafka доступна на localhost:9092, Collector — на localhost:8080.

   Итог проверки на стандартных топиках:

   ```text
   INTEGRATION_SUCCESS: HTTP_200=27; AVRO=27; INVALID_HTTP=110; CONCURRENT=16
   ```

   Проверены пять типов датчиков и четыре типа хабов. Получены 22 сообщения датчиков и 5 сообщений хабов. Для всех сообщений проверены двоичное чтение официальными Avro-классами, отсутствие лишних байтов, полное содержимое payload, ключ hubId, временная метка Kafka, CREATE_TIME и сохранение времени события с точностью до миллисекунд. Проверены время по умолчанию, нулевые значения необязательных показаний света, отрицательная температура, false, nullable значения сценария, шесть типов условий, три операции и четыре действия. Шестнадцать запросов отправлены параллельно.

   Из 110 некорректных запросов 108 вернули 400, два с text/plain — 415. Проверены отсутствие/null каждого обязательного поля верхнего уровня по OpenAPI, неправильные даты, неизвестные и отсутствующие типы, сломанный/пустой JSON, null вместо тела, пустые списки сценария, null-элементы, неправильные вложенные объекты и короткие имена сценариев. Дополнительных сообщений от этих запросов в проверяемых топиках не обнаружено.

   До исправления отдельно воспроизведён дефект температуры: HTTP 200, но официальный reader прочитал 17/56 вместо отправленных 25/77 и оставил непрочитанные байты. Эта исходная диагностическая проверка завершилась AssertionError, как и ожидалось при подтверждении дефекта. После исправления полный интеграционный сценарий прочитал правильную температуру и всё сообщение целиком.

   При штатном завершении Collector через SpringApplicationAdmin подтверждены вызов закрытия Kafka Producer, закрытие Metrics и JmxReporter, снятие регистрации kafka.producer. Все запущенные для проверки процессы Collector остановлены. Kafka остановлена через Compose, контейнеры и данные сохранены.

5. Официальные тесты Практикума

   Использован неизменённый `hub-router/scripts/hub-router.jar`, режим COLLECTION, транспорт HTTP/JSON. Команда успешного прогона:

   ```powershell
   & "$env:JAVA_HOME\bin\java.exe" -jar hub-router/scripts/hub-router.jar `
     --hub-router.execution.mode=COLLECTION `
     --hub-router.execution.collector.mode=http `
     --hub-router.execution.collector.port=8080 `
     --hub-router.execution.immediate-logging.enabled=false `
     --hub-router.execution.output.info-enabled=true `
     --hub-router.execution.output.trace-enabled=true `
     --hub-router.execution.output.console=true `
     --hub-router.skip-summary-on-startup=false `
     --hub-router.kafka.topics.sensor-events=telemetry.sensors.review.20261215.v1 `
     --hub-router.kafka.topics.hub-events=telemetry.hubs.review.20261215.v1 `
     --hub-router.execution.output.file=true `
     "--hub-router.execution.output.file-path=$env:TEMP/collector-final-review-20261215/official-clean-report.txt"
   ```

   Для этого прогона Collector запускался с дополнительными CLI-параметрами:

   ```text
   --collector.kafka.topics.sensors=telemetry.sensors.review.20261215.v1
   --collector.kafka.topics.hubs=telemetry.hubs.review.20261215.v1
   ```

   Итог: код процесса 0, «Обнаружено 0 ошибок». Сценарий отправил 12 событий хабов и 34 события датчиков. Это число событий официальной сцены, а не количество JUnit-тестов.

   Перед успешным прогоном было два диагностических запуска:

   - Попытка получить справку через `java -jar ... info` фактически запустила настройки по умолчанию с gRPC на 59091 и завершилась с 42 ошибками соединения. Этот запуск не является проверкой реализации HTTP Collector.
   - Первый правильно настроенный HTTP-прогон на стандартных топиках завершился с кодом 40 и 40 ошибками из-за чтения сообщений от предшествующего интеграционного сценария. В отчёте явно видны чуждые текущей сцене `review-...` и `probe-temperature`. Hub-router читает поток с начала и сравнивает его с текущей сценой без изоляции по запуску.

   Автоматическая проверка безопасности отклонила удаление записей до offsets 24 и 17: удаление необратимо, принадлежность всех записей только этой сессии сочтена недостаточно доказанной. Удаление не выполнялось. Успешный повтор использовал поддерживаемую конфигурацию отдельных пустых топиков. Содержимое официальных тестов и JAR не менялось. SHA-256 JAR до и после официального прогона: `78ADDD8F0C7FBAE0CA3898F42BD9C6CD9149F79CD96377F8C3294892A5B0D890`.

6. Обнаруженные проблемы и ревью

   - Исправленная ошибка: `telemetry/serialization/avro-schemas/src/main/avro/telemetry/SensorEvent.avdl:25`. В TemperatureSensorAvro были лишние id, hubId и timestamp. Они меняли формат двоичного payload относительно официальной схемы. Связанный маппинг находился в `telemetry/collector/src/main/java/ru/yandex/practicum/collector/mapper/SensorEventMapper.java:29`.
   - Исправленный пробел покрытия: тестов контроллера не было. Добавлен `telemetry/collector/src/test/java/ru/yandex/practicum/collector/controller/EventControllerTest.java:31`.
   - Замечание к официальному BAT: `hub-router/scripts/windows/1-collector-json-tests.bat:20` запускает системный java, а строка 22 включает HTTP без переопределения порта. В поставляемой конфигурации JAR порт по умолчанию 59091. Поэтому использован предусмотренный прямой запуск JAR на JDK 21 с явным 8080. Официальный скрипт не исправлялся.

   REST-маршруты, consumes application/json, полиморфная десериализация, все девять типов событий, обязательные поля верхнего уровня, перечисления и основные ограничения сверены с OpenAPI. Необязательные linkQuality/luminosity у LightSensorEvent оставлены примитивными: спецификация не требует их наличия, фактическое значение по умолчанию проверено.

   Вложенные ScenarioCondition/DeviceAction валидируются строже формального required в OpenAPI: код требует идентификаторы, типы и операцию условия, тогда как спецификация не перечисляет required для этих двух моделей. Эти поля обязательны в Avro; существующая проверка предотвращает NPE и не отключалась.

   После исправления нормализованные структурные отпечатки обеих корневых схем совпадают с официальной библиотекой, включая вложенные записи, перечисления и порядок union:

   ```text
   SensorEventAvro=2057190948292988200
   HubEventAvro=-6955972288221410389
   ```

   Продюсер общий и рассчитан на многопоточное использование; мапперы не хранят изменяемое состояние; сериализатор создаёт writer/encoder/buffer на вызов. Синхронные ошибки send и асинхронные ошибки callback переводятся в exceptional future и логируются; контроллер возвращает 500 при таком завершении. Ресурс закрывается Spring через `@Bean(destroyMethod = "close")` в KafkaProducerConfig.java:20. Подтверждённых дополнительных ошибок многопоточности, утечек и оснований менять архитектуру или добавлять абстракции не обнаружено.

7. Изменённые в ходе проверки файлы

   | Файл | Причина |
   | --- | --- |
   | telemetry/serialization/avro-schemas/src/main/avro/telemetry/SensorEvent.avdl | Удалены три лишних поля температурного payload |
   | telemetry/collector/src/main/java/ru/yandex/practicum/collector/mapper/SensorEventMapper.java | Конструктор температурного payload приведён к официальной схеме |
   | telemetry/collector/src/test/java/ru/yandex/practicum/collector/mapper/EventMapperTest.java | Локальное ожидание температуры приведено к исправленному контракту |
   | telemetry/collector/src/test/java/ru/yandex/practicum/collector/controller/EventControllerTest.java | Добавлены шесть тестов MVC, асинхронности и ошибок |
   | telemetry/collector/src/test/java/ru/yandex/practicum/collector/kafka/AvroSerializerTest.java | Добавлены независимый бинарный контракт температуры и ошибка сериализации |
   | telemetry/collector/src/test/java/ru/yandex/practicum/collector/kafka/KafkaEventPublisherTest.java | Добавлена синхронная ошибка отправки |
   | COLLECTOR_REVIEW.md | Сохранён этот отчёт |

   На старте уже имелось много staged/unstaged пользовательских изменений, включая Collector, обе Avro-схемы, POM и два JAR. Существующие изменения не сбрасывались; индекс целенаправленно не менялся, git add/commit/push/merge и создание PR не выполнялись. POM, Compose, HubEvent.avdl и официальные тесты в ходе проверки не редактировались. Все изменения ограничены исправлением подтверждённого дефекта и тестами.

8. Оставшиеся замечания и пределы проверки

   - Для повторного запуска необходимо явно выбирать JDK 21 и порт HTTP 8080; системный PATH и официальный BAT оставлены в исходном состоянии.
   - Официальному сценарию нужны чистые отдельные топики. Тестовые сообщения в стандартных топиках не удалены; два дополнительных тестовых топика также сохранены.
   - Ошибки Kafka проверены модульно для синхронного и асинхронного путей. Длительное полное отключение реального брокера, исчерпание буфера продюсера и нагрузочное испытание отдельно не выполнялись. `Producer.send` может ожидать метаданные/буфер до max.block.ms; проверка асинхронного MVC сама по себе не доказывает отсутствие блокировок при отказе инфраструктуры.
   - Автоматический workflow Практикума в GitHub не запускался. Проверен локальный официальный сценарий COLLECTION/HTTP. Его стандартная сцена не заменяет отдельные проверки всех девяти типов событий; они выполнены интеграционным сценарием.
   - Не измерялся процент покрытия кода. Вывод о покрытии основан на выполненных сценариях.
   - Автопроверка безопасности заблокировала только удаление записей; для завершения тестирования использован способ без удаления данных. Невыполненных обязательных проверок из-за этого не осталось.

9. Готовность к ревью

   Код Collector готов к отправке PR на ревью в рамках проверенного первого этапа: подтверждённая ошибка контракта исправлена, 27 модульных тестов проходят, стандартные топики и все типы событий проверены реальными HTTP/Kafka-вызовами, локальный официальный HTTP-сценарий завершился без ошибок на изолированных топиках. Состояние индекса и отправку изменений пользователь выполняет самостоятельно; PR не создавался.

   Подробные артефакты сохранены в [telemetry/collector/target/final-review](telemetry/collector/target/final-review), включая [финальный Maven test](telemetry/collector/target/final-review/maven-final-test.log), [package](telemetry/collector/target/final-review/maven-final-package.log), [интеграционную проверку](telemetry/collector/target/final-review/integration-final.log), [официальный успешный отчёт](telemetry/collector/target/final-review/official-clean-report.txt), исходный неуспешный HTTP-прогон и проверку дефекта температуры. Каталог target игнорируется Git и удаляется при следующем `mvn clean`; этот отчёт хранится отдельно.
