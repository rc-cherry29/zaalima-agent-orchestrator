
package com.zaalima.orchestrator.executor;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class ThreadComparisonDemo {

    private static final int TASK_COUNT = 5;

    public static void main(String[] args)
            throws InterruptedException {

        System.out.println("===== PLATFORM THREADS =====");

        long platformStart = System.currentTimeMillis();

        try (ExecutorService executor =
                     Executors.newFixedThreadPool(5)) {

            for (int i = 1; i <= TASK_COUNT; i++) {

                int taskId = i;

                executor.submit(() -> performTask(taskId));
            }
        }

        long platformEnd = System.currentTimeMillis();

        System.out.println(
                "Platform Threads Time: "
                        + (platformEnd - platformStart) + " ms"
        );

        System.out.println("\n===== VIRTUAL THREADS =====");

        long virtualStart = System.currentTimeMillis();

        try (ExecutorService executor =
                     Executors.newVirtualThreadPerTaskExecutor()) {

            for (int i = 1; i <= TASK_COUNT; i++) {

                int taskId = i;

                executor.submit(() -> performTask(taskId));
            }
        }

        long virtualEnd = System.currentTimeMillis();

        System.out.println(
                "Virtual Threads Time: "
                        + (virtualEnd - virtualStart) + " ms"
        );
    }

    private static void performTask(int taskId) {

        System.out.println(
                "Task " + taskId
                        + " | Thread: " + Thread.currentThread()
                        + " | Virtual: "
                        + Thread.currentThread().isVirtual()
        );

        try {
            Thread.sleep(1000);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}
