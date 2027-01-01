package com.ecommerce.platform.security;

import com.ecommerce.platform.common.exception.GlobalExceptionHandler;
import com.ecommerce.platform.security.model.Role;
import com.ecommerce.platform.security.model.User;
import com.ecommerce.platform.security.repository.UserRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.security.crypto.password.PasswordEncoder;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = {
        "ADMIN_EMAIL=admin@test.com",
        "ADMIN_PASSWORD=test-admin-password",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"
})
class SafetyFixesTest {

    @Autowired private UserRepository userRepository;
    @Autowired private PasswordEncoder passwordEncoder;

    @Test
    void createsAdminAtStartup() {
        User admin = userRepository.findByEmail("admin@test.com").orElseThrow();

        assertEquals(Role.ROLE_ADMIN, admin.getRole());
        assertTrue(passwordEncoder.matches("test-admin-password", admin.getPassword()));
    }

    @Test
    void hidesInternalErrorDetails() {
        var response = new GlobalExceptionHandler()
                .handleGenericException(new RuntimeException("secret database detail"));

        assertEquals("Something went wrong. Please try again later.", response.getBody().message());
    }
}