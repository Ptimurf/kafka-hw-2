package com.example.hw_2.processors;

import com.example.hw_2.dto.message.MessageDto;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.util.ObjectUtils;

import static com.example.hw_2.config.KafkaConfig.BLOCKED_WORDS_STORE;

public class BlockedWordsProcessor implements Processor<String, MessageDto, String, MessageDto> {

    private ProcessorContext<String, MessageDto> context;
    private static final String STRING_REPLACE = "***";

    @Override
    public void init(ProcessorContext<String, MessageDto> context) {
        this.context = context;
    }

    @Override
    public void process(Record<String, MessageDto> record) {
        ReadOnlyKeyValueStore<String, String> stateStore = context.getStateStore(BLOCKED_WORDS_STORE);
        if (record.value() == null || ObjectUtils.isEmpty(record.value().getMessage())) {
            context.forward(record);
        } else {
            StringBuilder stringBuilder = new StringBuilder();
            String[] words = record.value().getMessage().split(" ");
            if (words.length > 0) {
                stringBuilder.append(words[0]);
            }
            for (int i = 1; i < words.length; i++) {
                String word = words[i];
                if (stateStore.get(word) == null) {
                    stringBuilder.append(" ");
                    stringBuilder.append(word);
                } else {
                    stringBuilder.append(" ");
                    stringBuilder.append(STRING_REPLACE);
                }
            }
            record.value().setMessage(stringBuilder.toString());
            context.forward(record);
        }
    }

    @Override
    public void close() {
        Processor.super.close();
    }

}
