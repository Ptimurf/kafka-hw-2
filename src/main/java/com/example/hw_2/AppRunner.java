package com.example.hw_2;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import org.apache.kafka.streams.KafkaStreams;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Service;

import static lombok.AccessLevel.PRIVATE;

@Service
@RequiredArgsConstructor
@FieldDefaults(makeFinal = true, level = PRIVATE)
public class AppRunner implements ApplicationRunner {

    KafkaStreams kafkaStreams;

    @Override
    public void run(ApplicationArguments args) {
        kafkaStreams.start();
    }

    @PreDestroy
    public void preDestroy() {
        kafkaStreams.close();
    }

}
