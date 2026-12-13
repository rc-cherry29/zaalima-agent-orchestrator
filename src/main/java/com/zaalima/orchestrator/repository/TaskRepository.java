
package com.zaalima.orchestrator.repository;

import com.zaalima.orchestrator.entity.AgentTask;

import org.springframework.stereotype.Repository;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Repository
public class TaskRepository {

    private final Map<String, AgentTask> tasks =
            new ConcurrentHashMap<>();

    // Save a new task
    public AgentTask save(AgentTask task) {
        tasks.put(task.getTaskId(), task);
        return task;
    }

    // Find task using task ID
    public AgentTask findById(String taskId) {
        return tasks.get(taskId);
    }

    // Retrieve all tasks
    public Map<String, AgentTask> findAll() {
        return Map.copyOf(tasks);
    }

    // Check whether task exists
    public boolean existsById(String taskId) {
        return tasks.containsKey(taskId);
    }
}
