package com.example.hw_2.dto.blocked;

import org.apache.kafka.common.serialization.Serdes;

public class BlockedUsersDtoSerdes extends Serdes.WrapperSerde<BlockedUsersDto> {

    public BlockedUsersDtoSerdes() {
        super(new BlockedUsersDtoSerializer(), new BlockedUsersDtoDeserializer());
    }

}
