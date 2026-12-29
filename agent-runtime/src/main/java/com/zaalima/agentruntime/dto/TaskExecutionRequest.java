package com.zaalima.agentruntime.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public class TaskExecutionRequest {

    @NotBlank(message = "Task ID cannot be empty")
    private String taskId;

    @NotBlank(message = "Task description cannot be empty")
    private String taskDescription;

    @Min(value = 1, message = "Execution duration must be at least 1 second")
    @Max(value = 120, message = "Execution duration cannot exceed 120 seconds")
    private int executionDurationSeconds = 5;

    public TaskExecutionRequest() {
    }

    public TaskExecutionRequest(
            String taskId,
            String taskDescription,
            int executionDurationSeconds) {

        this.taskId = taskId;
        this.taskDescription = taskDescription;
        this.executionDurationSeconds = executionDurationSeconds;
    }

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public String getTaskDescription() {
        return taskDescription;
    }

    public void setTaskDescription(String taskDescription) {
        this.taskDescription = taskDescription;
    }

    public int getExecutionDurationSeconds() {
        return executionDurationSeconds;
    }

    public void setExecutionDurationSeconds(int executionDurationSeconds) {
        this.executionDurationSeconds = executionDurationSeconds;
    }
}