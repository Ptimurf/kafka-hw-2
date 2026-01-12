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
            String newMessage = "";
            for (String word : record.value().getMessage().split(" ")) {
                if (stateStore.get(word) == null) {
                    newMessage += " " + word;
                } else {
                    newMessage += " " + "***";
                }
            }
            record.value().setMessage(newMessage);
            context.forward(record);
        }
    }

    @Override
    public void close() {
        Processor.super.close();
    }

}
