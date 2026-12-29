package com.zaalima.agentruntime.service;

import com.zaalima.agentruntime.dto.TaskExecutionRequest;
import com.zaalima.agentruntime.dto.TaskExecutionResponse;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
public class AgentTaskService {

    private final String agentName;

    public AgentTaskService(
            @Value("${agent.runtime.name:ResearchAgent}")
            String agentName) {

        this.agentName = agentName;
    }

    // Execute a task inside this independent Agent Runtime.
    public TaskExecutionResponse executeTask(
            TaskExecutionRequest request) {

        // Record the execution start time.
        LocalDateTime startedAt = LocalDateTime.now();

        long startTime = System.nanoTime();

        try {
            // Validate the task duration.
            int duration = request.getExecutionDurationSeconds();

            if (duration < 1 || duration > 120) {
                throw new IllegalArgumentException(
                        "Execution duration must be between 1 and 120 seconds"
                );
            }

            System.out.println("========== AGENT TASK STARTED ==========");
            System.out.println("Agent: " + agentName);
            System.out.println("Task ID: " + request.getTaskId());
            System.out.println("Task: " + request.getTaskDescription());
            System.out.println("Executing Thread: " + Thread.currentThread());

            // Simulate independent agent processing for this first version.
            Thread.sleep(duration * 1000L);

            // Generate a demonstration result.
            String result = "Agent " + agentName
                    + " successfully processed task: "
                    + request.getTaskDescription();

            // Measure actual execution time.
            long executionTimeMillis =
                    (System.nanoTime() - startTime) / 1_000_000;

            LocalDateTime completedAt = LocalDateTime.now();

            System.out.println("Task completed successfully.");
            System.out.println("Execution time: "
                    + executionTimeMillis + " ms");
            System.out.println("========== AGENT TASK COMPLETED ==========");

            return new TaskExecutionResponse(
                    request.getTaskId(),
                    agentName,
                    "COMPLETED",
                    result,
                    startedAt,
                    completedAt,
                    executionTimeMillis
            );

        } catch (InterruptedException exception) {

            // Preserve the interruption signal.
            Thread.currentThread().interrupt();

            throw new IllegalStateException(
                    "Agent task execution was interrupted",
                    exception
            );
        }
    }
}