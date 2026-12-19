
package com.zaalima.orchestrator.entity;

public class NodeMetrics {

    private final double cpuUtilization;
    private final double memoryUtilization;
    private final int activeTaskCount;
    private final int maxConcurrentTasks;

    public NodeMetrics(
            double cpuUtilization,
            double memoryUtilization,
            int activeTaskCount,
            int maxConcurrentTasks) {

        if (cpuUtilization < 0 || cpuUtilization > 100) {
            throw new IllegalArgumentException(
                    "CPU utilization must be between 0 and 100"
            );
        }

        if (memoryUtilization < 0 || memoryUtilization > 100) {
            throw new IllegalArgumentException(
                    "Memory utilization must be between 0 and 100"
            );
        }

        if (activeTaskCount < 0 || maxConcurrentTasks <= 0) {
            throw new IllegalArgumentException(
                    "Invalid task capacity values"
            );
        }

        this.cpuUtilization = cpuUtilization;
        this.memoryUtilization = memoryUtilization;
        this.activeTaskCount = activeTaskCount;
        this.maxConcurrentTasks = maxConcurrentTasks;
    }

    public double getCpuUtilization() {
        return cpuUtilization;
    }

    public double getMemoryUtilization() {
        return memoryUtilization;
    }

    public int getActiveTaskCount() {
        return activeTaskCount;
    }

    public int getMaxConcurrentTasks() {
        return maxConcurrentTasks;
    }

    public double getTaskLoadPercentage() {
        return Math.min(
                100.0,
                (activeTaskCount * 100.0) / maxConcurrentTasks
        );
    }

    public double calculateUtilizationScore() {

        return (0.5 * cpuUtilization)
                + (0.3 * memoryUtilization)
                + (0.2 * getTaskLoadPercentage());
    }

    public boolean hasAvailableCapacity() {
        return activeTaskCount < maxConcurrentTasks;
    }
}
