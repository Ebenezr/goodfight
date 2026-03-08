package com.blind.goodfight.service;

import com.blind.goodfight.config.KafkaConfig;
import com.blind.goodfight.dto.UserRegisteredEvent;
import com.blind.goodfight.dto.UserRegistrationRequest;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Service
@RequiredArgsConstructor
public class UserRegistrationService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public UserRegisteredEvent registerUser(UserRegistrationRequest request) {
        // 1. Create the user (simulated — in real app you'd save to a database)
        String userId = UUID.randomUUID().toString();
        log.info("Registering user: {} with email: {}", request.getUsername(), request.getEmail());

        UserRegisteredEvent event = UserRegisteredEvent.builder()
                .userId(userId)
                .username(request.getUsername())
                .email(request.getEmail())
                .fullName(request.getFullName())
                .registeredAt(Instant.now())
                .build();

        // 2. Publish event to Kafka so other services can react
        publishUserRegisteredEvent(event);

        log.info("User registered successfully with id: {}", userId);
        return event;
    }

    private void publishUserRegisteredEvent(UserRegisteredEvent event) {
        try {
            String payload = objectMapper.writeValueAsString(event);
            log.info("Publishing user-registered event for user: {}", event.getUserId());
            kafkaTemplate.send(KafkaConfig.USER_REGISTERED_TOPIC, event.getUserId(), payload)
                    .get(10, TimeUnit.SECONDS);
            log.info("User-registered event published successfully");
        } catch (JacksonException e) {
            throw new RuntimeException("Failed to serialize user registered event", e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to publish user registered event", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while publishing user registered event", e);
        } catch (TimeoutException e) {
            throw new RuntimeException("Timed out publishing user registered event", e);
        }
    }
}

