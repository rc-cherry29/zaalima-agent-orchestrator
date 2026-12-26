
package com.zaalima.orchestrator.entity;

import com.zaalima.orchestrator.enums.AgentStatus;

public class Agent {

    private String agentId;
    private String agentName;
    private AgentStatus status;
    private String endpoint;

    // Node utilization metrics
    private double cpuUtilization;
    private double memoryUtilization;
    private int activeTaskCount;

    // Default constructor for Jackson JSON deserialization
    public Agent() {
    }

    public Agent(String agentId, String agentName,
                 AgentStatus status, String endpoint) {

        this.agentId = agentId;
        this.agentName = agentName;
        this.status = status;
        this.endpoint = endpoint;

        this.cpuUtilization = 0.0;
        this.memoryUtilization = 0.0;
        this.activeTaskCount = 0;
    }

    // Getters
    public String getAgentId() {
        return agentId;
    }

    public String getAgentName() {
        return agentName;
    }

    public AgentStatus getStatus() {
        return status;
    }

    public String getEndpoint() {
        return endpoint;
    }

    public synchronized double getCpuUtilization() {
        return cpuUtilization;
    }

    public synchronized double getMemoryUtilization() {
        return memoryUtilization;
    }

    public synchronized int getActiveTaskCount() {
        return activeTaskCount;
    }

    // Setters
    public void setAgentId(String agentId) {
        this.agentId = agentId;
    }

    public void setAgentName(String agentName) {
        this.agentName = agentName;
    }

    public void setStatus(AgentStatus status) {
        this.status = status;
    }

    public void setEndpoint(String endpoint) {
        this.endpoint = endpoint;
    }

    public synchronized void setCpuUtilization(double cpuUtilization) {
        if (cpuUtilization < 0 || cpuUtilization > 100) {
            throw new IllegalArgumentException(
                    "CPU utilization must be between 0 and 100"
            );
        }
        this.cpuUtilization = cpuUtilization;
    }

    public synchronized void setMemoryUtilization(double memoryUtilization) {
        if (memoryUtilization < 0 || memoryUtilization > 100) {
            throw new IllegalArgumentException(
                    "Memory utilization must be between 0 and 100"
            );
        }
        this.memoryUtilization = memoryUtilization;
    }

    public synchronized void setActiveTaskCount(int activeTaskCount) {
        if (activeTaskCount < 0) {
            throw new IllegalArgumentException(
                    "Active task count cannot be negative"
            );
        }
        this.activeTaskCount = activeTaskCount;
    }


    public synchronized boolean tryReserveTaskSlot(int maxConcurrentTasks) {
        if (status == AgentStatus.OFFLINE) {
            return false;
        }

        if (activeTaskCount >= maxConcurrentTasks) {
            return false;
        }

        activeTaskCount++;
        return true;
    }

    public synchronized void releaseTaskSlot() {
        if (activeTaskCount > 0) {
            activeTaskCount--;
        }
    }

}
