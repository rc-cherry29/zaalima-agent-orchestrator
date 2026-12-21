
package com.zaalima.orchestrator.controller;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

@RestController
@RequestMapping("/internal/benchmark")
@ConditionalOnProperty(
        prefix = "app.benchmark",
        name = "enabled",
        havingValue = "true"
)
public class BenchmarkController {

    private final AtomicInteger activeRequests = new AtomicInteger(0);

    private final AtomicInteger peakActiveRequests = new AtomicInteger(0);

    @GetMapping("/hold")
    public ResponseEntity<Map<String, Object>> holdConnection(
            @RequestParam(defaultValue = "10") int seconds) {

        if (seconds < 1 || seconds > 30) {
            return ResponseEntity.badRequest().body(
                    Map.of(
                            "error",
                            "Duration must be between 1 and 30 seconds"
                    )
            );
        }

        int activeAtStart = activeRequests.incrementAndGet();

        peakActiveRequests.accumulateAndGet(
                activeAtStart,
                Math::max
        );

        Thread currentThread = Thread.currentThread();

        try {
            Thread.sleep(seconds * 1000L);

            return ResponseEntity.ok(
                    Map.of(
                            "status", "SUCCESS",
                            "virtualThread", currentThread.isVirtual(),
                            "threadName", currentThread.toString(),
                            "holdSeconds", seconds,
                            "activeAtStart", activeAtStart,
                            "peakActiveRequests", peakActiveRequests.get()
                    )
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            return ResponseEntity
                    .status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(
                            Map.of(
                                    "status", "INTERRUPTED",
                                    "message", "Benchmark request interrupted"
                            )
                    );

        } finally {
            activeRequests.decrementAndGet();
        }
    }

    @GetMapping("/stats")
    public Map<String, Object> getStats() {

        return Map.of(
                "currentActiveRequests", activeRequests.get(),
                "peakActiveRequests", peakActiveRequests.get()
        );
    }

    @PostMapping("/reset")
    public Map<String, Object> resetStats() {

        int current = activeRequests.get();
        peakActiveRequests.set(current);

        return Map.of(
                "message", "Benchmark peak counter reset",
                "currentActiveRequests", current,
                "peakActiveRequests", peakActiveRequests.get()
        );
    }
}
