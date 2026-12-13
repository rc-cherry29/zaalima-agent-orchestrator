package com.zaalima.orchestrator.dto;

import jakarta.validation.constraints.NotBlank;

public class TaskRequestDTO {

    @NotBlank(message = "Task description cannot be empty")
    private String taskDescription;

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
}