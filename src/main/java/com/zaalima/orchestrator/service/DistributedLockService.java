
package com.zaalima.orchestrator.service;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;

@Service
public class DistributedLockService {

    private final StringRedisTemplate redisTemplate;

    private static final String LOCK_PREFIX =
            "zaalima:lock:";

    private static final String RELEASE_LOCK_SCRIPT = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('del', KEYS[1])
            else
                return 0
            end
            """;

    public DistributedLockService(
            StringRedisTemplate redisTemplate) {

        this.redisTemplate = redisTemplate;
    }

    // Circuit Breaker and Bulkhead protect Redis lock acquisition.
    @CircuitBreaker(name = "redisLockAcquire")
    @Bulkhead(
            name = "redisLockAcquire",
            type = Bulkhead.Type.SEMAPHORE
    )
    public boolean acquireLock(
            String taskId,
            String ownerToken,
            Duration lockDuration) {

        if (taskId == null || taskId.isBlank()
                || ownerToken == null || ownerToken.isBlank()
                || lockDuration == null
                || lockDuration.isZero()
                || lockDuration.isNegative()) {

            throw new IllegalArgumentException(
                    "Invalid distributed lock parameters"
            );
        }

        String lockKey = LOCK_PREFIX + taskId;

        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(
                        lockKey,
                        ownerToken,
                        lockDuration
                );

        return Boolean.TRUE.equals(acquired);
    }

    // Release remains direct so Circuit Breaker state
    // cannot prevent an attempt to clean up an owned lock.
    public boolean releaseLock(
            String taskId,
            String ownerToken) {

        if (taskId == null || taskId.isBlank()
                || ownerToken == null || ownerToken.isBlank()) {

            throw new IllegalArgumentException(
                    "Task ID and owner token are required"
            );
        }

        String lockKey = LOCK_PREFIX + taskId;

        DefaultRedisScript<Long> script =
                new DefaultRedisScript<>();

        script.setScriptText(RELEASE_LOCK_SCRIPT);
        script.setResultType(Long.class);

        Long result = redisTemplate.execute(
                script,
                List.of(lockKey),
                ownerToken
        );

        return Long.valueOf(1L).equals(result);
    }
}
