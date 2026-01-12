package com.example.hw_2.config;

import com.example.hw_2.dto.blocked.BlockedUsersDto;
import com.example.hw_2.dto.blocked.BlockedUsersDtoSerdes;
import com.example.hw_2.dto.message.MessageDto;
import com.example.hw_2.dto.message.MessageDtoSerdes;
import com.example.hw_2.processors.BlockedWordsProcessor;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.CollectionUtils;

import java.util.HashSet;
import java.util.Properties;

import static java.util.Objects.nonNull;
import static org.apache.kafka.common.serialization.Serdes.Long;
import static org.apache.kafka.common.serialization.Serdes.String;
import static org.apache.kafka.streams.StreamsConfig.BOOTSTRAP_SERVERS_CONFIG;


@Configuration
@RequiredArgsConstructor
public class KafkaConfig {

    @Value("${kafka.servers}")
    private String bootstrapServers;

    private static final String MESSAGES_TOPIC = "messages";
    private static final String BLOCKED_USERS_TOPIC = "blocked_users";
    private static final String BLOCKED_WORDS_TOPIC = "blocked_words";
    public static final String AGGREGATED_BLOCKED_USERS_STORE = "aggregated_blocked_store";
    public static final String BLOCKED_WORDS_STORE = "blocked_words_store";
    private static final String FILTERED_MESSAGES_TOPIC = "filtered_messages";

    @Bean
    public KafkaStreams getKafkaStreams() {

        // Properties
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "streams-app");
        properties.put(BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, String().getClass());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, String().getClass());
        properties.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueExceptionHandler.class);

        StreamsBuilder streamsBuilder = new StreamsBuilder();

        // Create common stream with messages (key - userId, value - message dto)
        KStream<String, MessageDto> messagesStream = streamsBuilder.stream(MESSAGES_TOPIC, Consumed.with(String(), new MessageDtoSerdes()));

        // Create table with blocked users (key - userId, value - blocked users dto)
        KTable<String, BlockedUsersDto> blockedUsersKtable = getBlockedUsersKtable(streamsBuilder);

        // Get filtered messages stream after joining messages stream and blocked users table
        KStream<String, MessageDto> filteredMessagesStream = getFilteredMessagesStream(messagesStream, blockedUsersKtable);

        // Create global table with blocked words (key - word, value - any long)
        createBlockedWordsGlobalKtable(streamsBuilder);

        // Adding processor for filtering messages with blocked words
        filteredMessagesStream.process(BlockedWordsProcessor::new);

        // Writing fully filtered messages to another topic
        filteredMessagesStream.to(FILTERED_MESSAGES_TOPIC, Produced.with(String(), new MessageDtoSerdes()));
        KafkaStreams kafkaStreams = new KafkaStreams(streamsBuilder.build(), properties);
        return kafkaStreams;
    }

    private void createBlockedWordsGlobalKtable(StreamsBuilder streamsBuilder) {
        streamsBuilder.globalTable(BLOCKED_WORDS_TOPIC, Consumed.with(String(), String()),
                Materialized.<String, String>as(Stores.inMemoryKeyValueStore(BLOCKED_WORDS_STORE))
                        .withKeySerde(String())
                        .withValueSerde(String()));
    }

    private KTable<String, BlockedUsersDto> getBlockedUsersKtable(StreamsBuilder streamsBuilder) {
        KStream<String, String> blockedUsersStream = streamsBuilder.stream(BLOCKED_USERS_TOPIC, Consumed.with(String(), String()));
        return blockedUsersStream
                .groupByKey()
                .aggregate(
                        () -> new BlockedUsersDto(new HashSet<>()),
                        (key, value, dto) -> {
                            dto.getUserIds().add(value);
                            return dto;
                        },
                        Materialized.<String, BlockedUsersDto>as(Stores.persistentKeyValueStore(AGGREGATED_BLOCKED_USERS_STORE))
                                .withKeySerde(String())
                                .withValueSerde(new BlockedUsersDtoSerdes())
                );

    }

    private KStream<String, MessageDto> getFilteredMessagesStream(KStream<String, MessageDto> messagesStream, KTable<String, BlockedUsersDto> blockedUsersKtable) {
        return messagesStream.leftJoin(blockedUsersKtable,
                        (message, blockedUsers) -> {
                            if (blockedUsers == null || CollectionUtils.isEmpty(blockedUsers.getUserIds())) {
                                return message;
                            } else if (blockedUsers.getUserIds().contains(message.getRecipientId())) {
                                return null;
                            }
                            return message;
                        })
                .filter((key, value) -> nonNull(value));
    }

}
