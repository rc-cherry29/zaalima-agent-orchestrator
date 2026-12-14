
package com.zaalima.orchestrator.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public class TaskRequestDTO {

    @NotBlank(message = "Task description cannot be empty")
    private String taskDescription;

    @Min(value = 1, message = "Execution duration must be at least 1 second")
    @Max(value = 120, message = "Execution duration cannot exceed 120 seconds")
    private int executionDurationSeconds = 5;

    public TaskRequestDTO() {
    }

    public TaskRequestDTO(String taskDescription) {
        this.taskDescription = taskDescription;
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
