
package com.zaalima.orchestrator.executor;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class VirtualThreadDemo {

    public static void main(String[] args) {

        System.out.println("Starting Virtual Thread Demo");

        try (ExecutorService executor =
                     Executors.newVirtualThreadPerTaskExecutor()) {

            for (int i = 1; i <= 5; i++) {

                int taskId = i;

                executor.submit(() -> {

                    try {
                        performTask(taskId);

                    } catch (InterruptedException exception) {

                        Thread.currentThread().interrupt();

                        System.out.println(
                                "Task " + taskId + " was interrupted"
                        );
                    }
                });
            }

            System.out.println("All tasks submitted.");
        }

        System.out.println("All tasks completed.");
    }

    private static void performTask(int taskId)
            throws InterruptedException {

        Thread currentThread = Thread.currentThread();

        System.out.println(
                "Task " + taskId
                        + " STARTED | Thread: " + currentThread
                        + " | Is Virtual: " + currentThread.isVirtual()
        );

        // Simulate an operation that takes time
        Thread.sleep(1000);

        System.out.println(
                "Task " + taskId + " COMPLETED"
        );
    }
}
