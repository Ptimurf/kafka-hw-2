package com.example.hw_2.dto.message;


import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;

public class MessageDtoDeserializer implements Deserializer<MessageDto> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public MessageDto deserialize(String s, byte[] data) {
        if (data == null) {
            return null;
        }
        try {
            return objectMapper.readValue(data, MessageDto.class);
        } catch (Exception e) {
            throw new RuntimeException("Ошибка десериализации объекта MessageDto", e);
        }
    }

}
