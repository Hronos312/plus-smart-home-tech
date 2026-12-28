package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import static ru.yandex.practicum.collector.mapper.EventFields.required;
import static ru.yandex.practicum.collector.mapper.EventFields.timestamp;

@Component
public class SensorEventMapper {

    public SensorEventAvro toAvro(SensorEventProto event) {
        SpecificRecord payload = switch (event.getPayloadCase()) {
            case CLIMATE_SENSOR -> {
                var sensor = event.getClimateSensor();
                yield new ClimateSensorAvro(sensor.getTemperatureC(), sensor.getHumidity(), sensor.getCo2Level());
            }
            case LIGHT_SENSOR -> {
                var sensor = event.getLightSensor();
                yield new LightSensorAvro(sensor.getLinkQuality(), sensor.getLuminosity());
            }
            case MOTION_SENSOR -> {
                var sensor = event.getMotionSensor();
                yield new MotionSensorAvro(sensor.getLinkQuality(), sensor.getMotion(), sensor.getVoltage());
            }
            case SWITCH_SENSOR -> new SwitchSensorAvro(event.getSwitchSensor().getState());
            case TEMPERATURE_SENSOR -> {
                var sensor = event.getTemperatureSensor();
                yield new TemperatureSensorAvro(sensor.getTemperatureC(), sensor.getTemperatureF());
            }
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Нет показаний датчика");
        };

        return new SensorEventAvro(required(event.getId(), "id"), required(event.getHubId(), "hubId"),
                timestamp(event.hasTimestamp(), event.getTimestamp()), payload);
    }
}
