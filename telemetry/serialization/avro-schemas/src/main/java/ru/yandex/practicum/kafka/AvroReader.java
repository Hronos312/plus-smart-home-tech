package ru.yandex.practicum.kafka;

import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;

import java.io.IOException;

public final class AvroReader {
    private AvroReader() {
    }

    public static <T extends SpecificRecord> T read(byte[] bytes, Class<T> type) {
        try {
            var reader = new SpecificDatumReader<>(type);
            return reader.read(null, DecoderFactory.get().binaryDecoder(bytes, null));
        } catch (IOException | RuntimeException e) {
            throw new IllegalArgumentException("Не удалось прочитать " + type.getSimpleName(), e);
        }
    }
}
