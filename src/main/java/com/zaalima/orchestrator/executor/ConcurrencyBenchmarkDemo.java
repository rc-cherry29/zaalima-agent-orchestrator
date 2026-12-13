
package com.zaalima.orchestrator.executor;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class ConcurrencyBenchmarkDemo {

    private static final int TASK_COUNT = 1000;
    private static final int PLATFORM_THREAD_COUNT = 100;

    public static void main(String[] args)
            throws InterruptedException {

        System.out.println("===== CONCURRENCY BENCHMARK =====");
        System.out.println("Total tasks: " + TASK_COUNT);

        // Test 1: Platform Threads
        AtomicInteger platformCompleted = new AtomicInteger(0);

        long platformStart = System.nanoTime();

        try (ExecutorService executor =
                     Executors.newFixedThreadPool(
                             PLATFORM_THREAD_COUNT)) {

            for (int i = 0; i < TASK_COUNT; i++) {

                executor.submit(() -> {
                    performTask();
                    platformCompleted.incrementAndGet();
                });
            }
        }

        long platformEnd = System.nanoTime();

        long platformTime =
                (platformEnd - platformStart) / 1_000_000;

        // Test 2: Virtual Threads
        AtomicInteger virtualCompleted = new AtomicInteger(0);

        long virtualStart = System.nanoTime();

        try (ExecutorService executor =
                     Executors.newVirtualThreadPerTaskExecutor()) {

            for (int i = 0; i < TASK_COUNT; i++) {

                executor.submit(() -> {
                    performTask();
                    virtualCompleted.incrementAndGet();
                });
            }
        }

        long virtualEnd = System.nanoTime();

        long virtualTime =
                (virtualEnd - virtualStart) / 1_000_000;

        // Display results
        System.out.println("\n===== RESULTS =====");

        System.out.println(
                "Platform Threads Completed: "
                        + platformCompleted.get()
        );

        System.out.println(
                "Platform Threads Time: "
                        + platformTime + " ms"
        );

        System.out.println();

        System.out.println(
                "Virtual Threads Completed: "
                        + virtualCompleted.get()
        );

        System.out.println(
                "Virtual Threads Time: "
                        + virtualTime + " ms"
        );
    }

    private static void performTask() {

        try {
            Thread.sleep(1000);

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();
        }
    }
}
