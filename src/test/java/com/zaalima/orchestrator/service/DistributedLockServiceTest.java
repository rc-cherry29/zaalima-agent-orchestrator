
package com.zaalima.orchestrator.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class DistributedLockServiceTest {

    @Autowired
    private DistributedLockService lockService;

    @Autowired
    private StringRedisTemplate redisTemplate;

    private String taskId;

    @BeforeEach
    void setUp() {
        taskId = "LOCK_TEST_" + UUID.randomUUID();
    }

    @Test
    void shouldAcquireLockSuccessfully() {

        boolean acquired = lockService.acquireLock(
                taskId,
                "INSTANCE_A",
                Duration.ofSeconds(10)
        );

        assertTrue(acquired);

        assertTrue(
                lockService.releaseLock(taskId, "INSTANCE_A")
        );
    }

    @Test
    void shouldPreventSecondInstanceFromAcquiringSameLock() {

        assertTrue(
                lockService.acquireLock(
                        taskId,
                        "INSTANCE_A",
                        Duration.ofSeconds(10)
                )
        );

        assertFalse(
                lockService.acquireLock(
                        taskId,
                        "INSTANCE_B",
                        Duration.ofSeconds(10)
                )
        );

        lockService.releaseLock(taskId, "INSTANCE_A");
    }

    @Test
    void shouldPreventWrongOwnerFromReleasingLock() {

        assertTrue(
                lockService.acquireLock(
                        taskId,
                        "INSTANCE_A",
                        Duration.ofSeconds(10)
                )
        );

        assertFalse(
                lockService.releaseLock(taskId, "INSTANCE_B")
        );

        assertFalse(
                lockService.acquireLock(
                        taskId,
                        "INSTANCE_B",
                        Duration.ofSeconds(10)
                )
        );

        assertTrue(
                lockService.releaseLock(taskId, "INSTANCE_A")
        );
    }

    @Test
    void shouldAllowCorrectOwnerToReleaseLock() {

        assertTrue(
                lockService.acquireLock(
                        taskId,
                        "INSTANCE_A",
                        Duration.ofSeconds(10)
                )
        );

        assertTrue(
                lockService.releaseLock(taskId, "INSTANCE_A")
        );

        assertTrue(
                lockService.acquireLock(
                        taskId,
                        "INSTANCE_B",
                        Duration.ofSeconds(10)
                )
        );

        assertTrue(
                lockService.releaseLock(taskId, "INSTANCE_B")
        );
    }

    @Test
    void shouldAllowLockAcquisitionAfterExpiration()
            throws InterruptedException {

        assertTrue(
                lockService.acquireLock(
                        taskId,
                        "INSTANCE_A",
                        Duration.ofMillis(500)
                )
        );

        Thread.sleep(800);

        assertTrue(
                lockService.acquireLock(
                        taskId,
                        "INSTANCE_B",
                        Duration.ofSeconds(10)
                )
        );

        assertTrue(
                lockService.releaseLock(taskId, "INSTANCE_B")
        );
    }
}
