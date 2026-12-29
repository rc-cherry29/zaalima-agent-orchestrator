package com.zaalima.agentruntime.dto;

import java.time.LocalDateTime;

public class TaskExecutionResponse {

    private String taskId;
    private String agentName;
    private String status;
    private String result;
    private LocalDateTime startedAt;
    private LocalDateTime completedAt;
    private long executionTimeMillis;

    public TaskExecutionResponse() {
    }

    public TaskExecutionResponse(
            String taskId,
            String agentName,
            String status,
            String result,
            LocalDateTime startedAt,
            LocalDateTime completedAt,
            long executionTimeMillis) {

        this.taskId = taskId;
        this.agentName = agentName;
        this.status = status;
        this.result = result;
        this.startedAt = startedAt;
        this.completedAt = completedAt;
        this.executionTimeMillis = executionTimeMillis;
    }

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public String getAgentName() {
        return agentName;
    }

    public void setAgentName(String agentName) {
        this.agentName = agentName;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getResult() {
        return result;
    }

    public void setResult(String result) {
        this.result = result;
    }

    public LocalDateTime getStartedAt() {
        return startedAt;
    }

    public void setStartedAt(LocalDateTime startedAt) {
        this.startedAt = startedAt;
    }

    public LocalDateTime getCompletedAt() {
        return completedAt;
    }

    public void setCompletedAt(LocalDateTime completedAt) {
        this.completedAt = completedAt;
    }

    public long getExecutionTimeMillis() {
        return executionTimeMillis;
    }

    public void setExecutionTimeMillis(long executionTimeMillis) {
        this.executionTimeMillis = executionTimeMillis;
    }
}