
package com.zaalima.orchestrator.service;

import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = {
        "spring.grpc.server.port=0"
})
class DistributedLockServiceTest {

    @Autowired
    private DistributedLockService lockService;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private CircuitBreakerRegistry circuitBreakerRegistry;

    @Autowired
    private BulkheadRegistry bulkheadRegistry;

    private String taskId;

    @BeforeEach
    void setUp() {

        taskId = "LOCK_TEST_" + UUID.randomUUID();

        // Reset Circuit Breaker state before every test.
        circuitBreakerRegistry
                .circuitBreaker("redisLockAcquire")
                .reset();
    }

    // ==========================================
    // EXISTING REDIS DISTRIBUTED LOCK TESTS
    // ==========================================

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

    // ==========================================
    // CIRCUIT BREAKER TESTS
    // ==========================================

    @Test
    void shouldOpenCircuitAfterFailureThreshold() {

        CircuitBreaker circuitBreaker =
                circuitBreakerRegistry
                        .circuitBreaker("redisLockAcquire");

        // Simulate five failed Redis calls.
        for (int i = 0; i < 5; i++) {

            circuitBreaker.onError(
                    0,
                    TimeUnit.MILLISECONDS,
                    new RuntimeException("Simulated Redis failure")
            );
        }

        // Failure rate should reach 100%, opening the circuit.
        assertEquals(
                CircuitBreaker.State.OPEN,
                circuitBreaker.getState()
        );

        // Further calls must be rejected.
        assertThrows(
                CallNotPermittedException.class,
                () -> lockService.acquireLock(
                        taskId,
                        "INSTANCE_A",
                        Duration.ofSeconds(10)
                )
        );
    }

    @Test
    void shouldRecoverAfterSuccessfulHalfOpenCalls() {

        CircuitBreaker circuitBreaker =
                circuitBreakerRegistry
                        .circuitBreaker("redisLockAcquire");

        // Force the circuit into OPEN state.
        circuitBreaker.transitionToOpenState();

        // Move to HALF_OPEN for recovery testing.
        circuitBreaker.transitionToHalfOpenState();

        assertEquals(
                CircuitBreaker.State.HALF_OPEN,
                circuitBreaker.getState()
        );

        // The configuration permits three recovery calls.
        for (int i = 0; i < 3; i++) {

            String recoveryTaskId =
                    taskId + "_RECOVERY_" + i;

            assertTrue(
                    lockService.acquireLock(
                            recoveryTaskId,
                            "INSTANCE_A",
                            Duration.ofSeconds(10)
                    )
            );

            assertTrue(
                    lockService.releaseLock(
                            recoveryTaskId,
                            "INSTANCE_A"
                    )
            );
        }

        // Three successful calls should close the circuit.
        assertEquals(
                CircuitBreaker.State.CLOSED,
                circuitBreaker.getState()
        );
    }

    // ==========================================
    // BULKHEAD TESTS
    // ==========================================

    @Test
    void shouldRejectCallsWhenBulkheadIsFull() {

        Bulkhead bulkhead =
                bulkheadRegistry.bulkhead("redisLockAcquire");

        int capacity =
                bulkhead.getBulkheadConfig().getMaxConcurrentCalls();

        assertEquals(5, capacity);

        int acquiredPermissions = 0;

        try {

            // Occupy every available Bulkhead permission.
            for (int i = 0; i < capacity; i++) {

                bulkhead.acquirePermission();
                acquiredPermissions++;
            }

            // The annotated method must reject this call.
            assertThrows(
                    BulkheadFullException.class,
                    () -> lockService.acquireLock(
                            taskId,
                            "INSTANCE_A",
                            Duration.ofSeconds(10)
                    )
            );

        } finally {

            // Always restore the permissions.
            for (int i = 0; i < acquiredPermissions; i++) {
                bulkhead.releasePermission();
            }
        }
    }

    // ==========================================
    // VALIDATION TEST
    // ==========================================

    @Test
    void shouldNotCountInvalidArgumentsAsCircuitBreakerFailures() {

        CircuitBreaker circuitBreaker =
                circuitBreakerRegistry
                        .circuitBreaker("redisLockAcquire");

        assertThrows(
                IllegalArgumentException.class,
                () -> lockService.acquireLock(
                        "",
                        "INSTANCE_A",
                        Duration.ofSeconds(10)
                )
        );

        assertEquals(
                0,
                circuitBreaker.getMetrics().getNumberOfFailedCalls()
        );

        assertEquals(
                CircuitBreaker.State.CLOSED,
                circuitBreaker.getState()
        );
    }


    @Test
    void shouldPreventTwoIndependentClientsFromAcquiringSameLock()
            throws Exception {

        // Create a second independent Redis template and service.
        StringRedisTemplate secondRedisTemplate =
                new StringRedisTemplate(
                        redisTemplate.getConnectionFactory()
                );

        secondRedisTemplate.afterPropertiesSet();

        DistributedLockService secondInstance =
                new DistributedLockService(secondRedisTemplate);

        String ownerA = "INSTANCE_A_" + UUID.randomUUID();
        String ownerB = "INSTANCE_B_" + UUID.randomUUID();

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        boolean instanceAAcquired = false;
        boolean instanceBAcquired = false;

        try (ExecutorService executor =
                     Executors.newVirtualThreadPerTaskExecutor()) {

            // Client A attempts to acquire the lock.
            Future<Boolean> firstClient = executor.submit(() -> {

                ready.countDown();

                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Client A did not receive start signal"
                    );
                }

                return lockService.acquireLock(
                        taskId,
                        ownerA,
                        Duration.ofSeconds(15)
                );
            });

            // Client B attempts the same lock independently.
            Future<Boolean> secondClient = executor.submit(() -> {

                ready.countDown();

                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Client B did not receive start signal"
                    );
                }

                return secondInstance.acquireLock(
                        taskId,
                        ownerB,
                        Duration.ofSeconds(15)
                );
            });

            // Ensure both clients are ready before releasing them.
            assertTrue(
                    ready.await(5, TimeUnit.SECONDS),
                    "Both clients should become ready"
            );

            start.countDown();

            instanceAAcquired =
                    firstClient.get(10, TimeUnit.SECONDS);

            instanceBAcquired =
                    secondClient.get(10, TimeUnit.SECONDS);

            // Exactly one client must acquire the distributed lock.
            assertNotEquals(
                    instanceAAcquired,
                    instanceBAcquired,
                    "Only one independent client should acquire the same lock"
            );

            System.out.println("========== REDIS CONTENTION TEST ==========");
            System.out.println("Instance A acquired: " + instanceAAcquired);
            System.out.println("Instance B acquired: " + instanceBAcquired);
            System.out.println(
                    "Exactly one winner: "
                            + (instanceAAcquired ^ instanceBAcquired)
            );
            System.out.println("===========================================");

        } finally {

            // Release only locks successfully acquired by each owner.
            if (instanceAAcquired) {
                assertTrue(lockService.releaseLock(taskId, ownerA));
            }

            if (instanceBAcquired) {
                assertTrue(secondInstance.releaseLock(taskId, ownerB));
            }
        }
    }

}
