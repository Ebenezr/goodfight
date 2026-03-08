package com.blind.goodfight.kafka;

import com.blind.goodfight.config.KafkaConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class KafkaConsumerService {

    @KafkaListener(topics = KafkaConfig.TOPIC, groupId = "goodfight-group")
    public void consume(String message) {
        log.info("Consumed message: {}", message);
    }
}

