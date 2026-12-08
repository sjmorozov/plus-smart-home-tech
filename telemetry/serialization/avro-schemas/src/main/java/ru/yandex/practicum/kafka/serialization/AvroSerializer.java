package ru.yandex.practicum.kafka.serialization;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

public class AvroSerializer implements Serializer<SpecificRecordBase> {
    @Override
    public byte[] serialize(String topic, SpecificRecordBase event) {
        if (event == null) {
            return null;
        }

        try (ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            var encoder = EncoderFactory.get().binaryEncoder(output, null);
            var writer = new SpecificDatumWriter<SpecificRecordBase>(event.getSchema(), event.getSpecificData());
            writer.write(event, encoder);
            encoder.flush();
            return output.toByteArray();
        } catch (IOException | AvroRuntimeException e) {
            throw new SerializationException("Не удалось сериализовать Avro-событие для топика " + topic, e);
        }
    }
}
