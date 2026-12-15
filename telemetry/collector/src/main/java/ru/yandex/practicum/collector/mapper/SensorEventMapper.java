package ru.yandex.practicum.collector.mapper;

import org.apache.avro.specific.SpecificRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.model.sensor.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Component
public class SensorEventMapper {

    public SensorEventAvro toAvro(SensorEvent event) {
        SpecificRecord payload = switch (event) {
            case ClimateSensorEvent climate -> new ClimateSensorAvro(
                    climate.getTemperatureC(),
                    climate.getHumidity(),
                    climate.getCo2Level()
            );

            case LightSensorEvent light -> new LightSensorAvro(light.getLinkQuality(), light.getLuminosity());

            case MotionSensorEvent motion -> new MotionSensorAvro(
                    motion.getLinkQuality(),
                    motion.getMotion(),
                    motion.getVoltage()
            );

            case SwitchSensorEvent switchEvent -> new SwitchSensorAvro(switchEvent.getState());

            case TemperatureSensorEvent temperature -> new TemperatureSensorAvro(
                    temperature.getTemperatureC(),
                    temperature.getTemperatureF()
            );

            default -> throw new IllegalArgumentException("Неподдерживаемый тип события датчика: " + event.getType());
        };

        return new SensorEventAvro(event.getId(), event.getHubId(), event.getTimestamp(), payload);
    }
}
