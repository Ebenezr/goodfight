package com.blind.goodfight.controller;

import com.blind.goodfight.kafka.KafkaProducerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@RestController
@RequestMapping("/api/kafka")
@RequiredArgsConstructor
public class KafkaController {

    private final KafkaProducerService producerService;

    @PostMapping("/publish")
    public ResponseEntity<String> publish(@RequestParam String message) {
        try {
            producerService.sendMessage(message);
            return ResponseEntity.ok("Message sent: " + message);
        } catch (Exception e) {
            log.error("Failed to publish message to Kafka", e);
            return ResponseEntity.internalServerError()
                    .body("Failed to send message: " + e.getMessage());
        }
    }
}

