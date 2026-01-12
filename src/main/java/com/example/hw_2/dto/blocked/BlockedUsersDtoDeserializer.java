package com.example.hw_2.dto.blocked;


import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;

public class BlockedUsersDtoDeserializer implements Deserializer<BlockedUsersDto> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public BlockedUsersDto deserialize(String s, byte[] data) {
        if (data == null) {
            return null;
        }
        try {
            return objectMapper.readValue(data, BlockedUsersDto.class);
        } catch (Exception e) {
            throw new RuntimeException("Ошибка десериализации объекта BlockedUsersDto", e);
        }
    }

}
