package com.blind.goodfight.service;

import com.blind.goodfight.config.KafkaConfig;
import com.blind.goodfight.dto.UserRegisteredEvent;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final ObjectMapper objectMapper;

    @KafkaListener(topics = KafkaConfig.USER_REGISTERED_TOPIC, groupId = "notification-group")
    public void onUserRegistered(String message) {
        try {
            UserRegisteredEvent event = objectMapper.readValue(message, UserRegisteredEvent.class);

            log.info("=== NOTIFICATION SERVICE ===");
            log.info("New user registered! Sending welcome email...");
            log.info("To: {} ({})", event.getFullName(), event.getEmail());
            log.info("Username: {}", event.getUsername());
            log.info("User ID: {}", event.getUserId());
            log.info("Registered at: {}", event.getRegisteredAt());

            // Simulate sending a welcome email
            sendWelcomeEmail(event);

            log.info("Welcome email sent successfully to {}", event.getEmail());
            log.info("============================");

        } catch (JacksonException e) {
            log.error("Failed to deserialize user registered event: {}", message, e);
        }
    }

    private void sendWelcomeEmail(UserRegisteredEvent event) {
        // In a real application, you would integrate with an email service here
        // e.g., SendGrid, AWS SES, SMTP, etc.
        log.info("📧 Sending welcome email to {} at {}", event.getFullName(), event.getEmail());
        log.info("📧 Subject: Welcome to Goodfight, {}!", event.getUsername());
        log.info("📧 Body: Hi {}, your account has been created successfully. Your user ID is {}.",
                event.getFullName(), event.getUserId());
    }
}

