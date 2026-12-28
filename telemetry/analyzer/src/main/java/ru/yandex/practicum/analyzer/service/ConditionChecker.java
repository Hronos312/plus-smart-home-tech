package ru.yandex.practicum.analyzer.service;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

@Component
public class ConditionChecker {
    public boolean matches(Condition condition, SensorStateAvro state) {
        if (state == null || condition.getValue() == null) {
            return false;
        }
        Integer reading = getReading(condition.getType(), state.getData());
        if (reading == null) {
            return false;
        }
        return switch (condition.getOperation()) {
            case EQUALS -> reading.equals(condition.getValue());
            case GREATER_THAN -> reading > condition.getValue();
            case LOWER_THAN -> reading < condition.getValue();
        };
    }

    private Integer getReading(ConditionTypeAvro type, Object data) {
        return switch (type) {
            case MOTION -> data instanceof MotionSensorAvro motion ? toNumber(motion.getMotion()) : null;
            case SWITCH -> data instanceof SwitchSensorAvro sensor ? toNumber(sensor.getState()) : null;
            case LUMINOSITY -> data instanceof LightSensorAvro light ? light.getLuminosity() : null;
            case CO2LEVEL -> data instanceof ClimateSensorAvro climate ? climate.getCo2Level() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro climate ? climate.getHumidity() : null;
            case TEMPERATURE -> {
                if (data instanceof TemperatureSensorAvro temperature) {
                    yield temperature.getTemperatureC();
                }
                yield data instanceof ClimateSensorAvro climate ? climate.getTemperatureC() : null;
            }
        };
    }

    private int toNumber(boolean value) {
        return value ? 1 : 0;
    }
}
