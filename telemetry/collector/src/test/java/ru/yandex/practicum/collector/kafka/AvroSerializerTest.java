package ru.yandex.practicum.collector.kafka;

import ru.yandex.practicum.kafka.AvroSerializer;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.avro.specific.SpecificDatumReader;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class AvroSerializerTest {

    private final AvroSerializer serializer = new AvroSerializer();

    private final Instant timestamp = Instant.parse("2024-08-06T15:11:24.157Z");

    @Test
    void shouldSerializeSensorEvent() throws Exception {
        SensorEventAvro event = new SensorEventAvro(
                "sensor-1",
                "hub-1",
                timestamp,
                new LightSensorAvro(75, 59)
        );

        byte[] bytes = serializer.serialize("telemetry.sensors.v1", event);

        assertNotNull(bytes);
        assertTrue(bytes.length > 0);

        SpecificDatumReader<SensorEventAvro> reader = new SpecificDatumReader<>(SensorEventAvro.class);

        SensorEventAvro result = reader.read(null, DecoderFactory.get().binaryDecoder(bytes, null));

        assertEquals(event, result);
    }

    @Test
    void shouldSerializeHubEvent() throws Exception {
        HubEventAvro event = new HubEventAvro(
                "hub-1",
                timestamp,
                new DeviceAddedEventAvro("sensor-1", DeviceTypeAvro.MOTION_SENSOR)
        );

        byte[] bytes = serializer.serialize("telemetry.hubs.v1", event);

        assertNotNull(bytes);
        assertTrue(bytes.length > 0);

        SpecificDatumReader<HubEventAvro> reader = new SpecificDatumReader<>(HubEventAvro.class);

        HubEventAvro result = reader.read(null, DecoderFactory.get().binaryDecoder(bytes, null));

        assertEquals(event, result);
    }

    @Test
    void shouldSerializeTemperaturePayloadUsingContractFieldsOnly() throws Exception {
        Schema schema = new Schema.Parser().parse("""
                {"type":"record","name":"TemperatureSensorAvro",
                 "namespace":"ru.yandex.practicum.kafka.telemetry.event",
                 "fields":[{"name":"temperature_c","type":"int"},
                           {"name":"temperature_f","type":"int"}]}
                """);
        byte[] bytes = serializer.serialize("telemetry.sensors.v1", new TemperatureSensorAvro(25, 77));
        var decoder = DecoderFactory.get().binaryDecoder(bytes, null);

        GenericRecord result = new GenericDatumReader<GenericRecord>(schema).read(null, decoder);

        assertEquals(25, result.get("temperature_c"));
        assertEquals(77, result.get("temperature_f"));
        assertTrue(decoder.isEnd());
    }

    @Test
    void shouldWrapInvalidRecordSerializationError() {
        SerializationException exception = assertThrows(SerializationException.class,
                () -> serializer.serialize("telemetry.sensors.v1", new SensorEventAvro()));

        assertNotNull(exception.getCause());
        assertTrue(exception.getMessage().contains("telemetry.sensors.v1"));
    }

    @Test
    void shouldReturnNullForNullEvent() {
        assertNull(serializer.serialize("telemetry.sensors.v1", null));
    }
}
