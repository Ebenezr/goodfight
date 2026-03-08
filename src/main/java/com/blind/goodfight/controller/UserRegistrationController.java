package com.blind.goodfight.controller;

import com.blind.goodfight.dto.UserRegisteredEvent;
import com.blind.goodfight.dto.UserRegistrationRequest;
import com.blind.goodfight.service.UserRegistrationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@RestController
@RequestMapping("/api/users")
@RequiredArgsConstructor
public class UserRegistrationController {

    private final UserRegistrationService registrationService;

    @PostMapping("/register")
    public ResponseEntity<UserRegisteredEvent> register(@RequestBody UserRegistrationRequest request) {
        try {
            UserRegisteredEvent event = registrationService.registerUser(request);
            return ResponseEntity.status(HttpStatus.CREATED).body(event);
        } catch (Exception e) {
            log.error("Failed to register user", e);
            return ResponseEntity.internalServerError().build();
        }
    }
}

