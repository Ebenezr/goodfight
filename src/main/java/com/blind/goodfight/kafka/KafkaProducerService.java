package com.blind.goodfight.kafka;

import com.blind.goodfight.config.KafkaConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaProducerService {

    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void sendMessage(String message) {
        try {
            log.info("Producing message: {}", message);
            kafkaTemplate.send(KafkaConfig.TOPIC, message).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("Message sent successfully");
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to send message to Kafka", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while sending message to Kafka", e);
        } catch (TimeoutException e) {
            throw new RuntimeException("Timed out sending message to Kafka", e);
        }
    }

    public void sendMessage(String key, String message) {
        try {
            log.info("Producing message with key [{}]: {}", key, message);
            kafkaTemplate.send(KafkaConfig.TOPIC, key, message).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("Message with key [{}] sent successfully", key);
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to send message to Kafka", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while sending message to Kafka", e);
        } catch (TimeoutException e) {
            throw new RuntimeException("Timed out sending message to Kafka", e);
        }
    }
}

