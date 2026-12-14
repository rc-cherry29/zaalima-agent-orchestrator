
package com.zaalima.orchestrator.entity;

import com.zaalima.orchestrator.enums.TaskStatus;

import java.time.LocalDateTime;

public class AgentTask {

    private String taskId;
    private String agentId;
    private String taskDescription;
    private TaskStatus status;
    private String result;
    private String errorMessage;
    private LocalDateTime createdAt;
    private LocalDateTime completedAt;

    public AgentTask() {
    }

    public AgentTask(
            String taskId,
            String agentId,
            String taskDescription,
            TaskStatus status,
            LocalDateTime createdAt) {

        this.taskId = taskId;
        this.agentId = agentId;
        this.taskDescription = taskDescription;
        this.status = status;
        this.createdAt = createdAt;
    }

    // Atomically mark task as running
    public synchronized boolean markRunning() {

        if (status != TaskStatus.QUEUED) {
            return false;
        }

        this.status = TaskStatus.RUNNING;
        return true;
    }

    // Atomically mark task as completed
    public synchronized boolean markCompleted(
            String result,
            LocalDateTime completedAt) {

        if (status != TaskStatus.RUNNING) {
            return false;
        }

        this.result = result;
        this.errorMessage = null;
        this.status = TaskStatus.COMPLETED;
        this.completedAt = completedAt;

        return true;
    }

    // Atomically mark task as failed
    public synchronized boolean markFailed(
            String errorMessage,
            LocalDateTime completedAt) {

        if (status != TaskStatus.RUNNING) {
            return false;
        }

        this.errorMessage = errorMessage;
        this.result = null;
        this.status = TaskStatus.FAILED;
        this.completedAt = completedAt;

        return true;
    }

    public synchronized TaskStatus cancelAndGetPreviousStatus(
            LocalDateTime completedAt) {

        if (status == TaskStatus.COMPLETED
                || status == TaskStatus.FAILED
                || status == TaskStatus.CANCELLED) {
            return null;
        }

        TaskStatus previousStatus = status;

        this.result = null;
        this.errorMessage = "Task was cancelled";
        this.status = TaskStatus.CANCELLED;
        this.completedAt = completedAt;

        return previousStatus;
    }

    // Getters
    public synchronized String getTaskId() {
        return taskId;
    }

    public synchronized String getAgentId() {
        return agentId;
    }

    public synchronized String getTaskDescription() {
        return taskDescription;
    }

    public synchronized TaskStatus getStatus() {
        return status;
    }

    public synchronized String getResult() {
        return result;
    }

    public synchronized String getErrorMessage() {
        return errorMessage;
    }

    public synchronized LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public synchronized LocalDateTime getCompletedAt() {
        return completedAt;
    }

    // Setters
    public synchronized void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public synchronized void setAgentId(String agentId) {
        this.agentId = agentId;
    }

    public synchronized void setTaskDescription(
            String taskDescription) {
        this.taskDescription = taskDescription;
    }

    public synchronized void setStatus(TaskStatus status) {
        this.status = status;
    }

    public synchronized void setResult(String result) {
        this.result = result;
    }

    public synchronized void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public synchronized void setCreatedAt(
            LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    public synchronized void setCompletedAt(
            LocalDateTime completedAt) {
        this.completedAt = completedAt;
    }
}
