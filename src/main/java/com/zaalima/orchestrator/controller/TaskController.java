
package com.zaalima.orchestrator.controller;

import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.service.TaskExecutionService;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/agents")
public class TaskController {

    private final TaskExecutionService taskExecutionService;

    public TaskController(
            TaskExecutionService taskExecutionService) {

        this.taskExecutionService = taskExecutionService;
    }

    // Submit a task to an agent
    @PostMapping("/{agentId}/tasks")
    public ResponseEntity<AgentTask> submitTask(
            @PathVariable String agentId,
            @RequestBody Map<String, String> request) {

        String taskDescription =
                request.get("taskDescription");

        AgentTask task = taskExecutionService.submitTask(
                agentId,
                taskDescription
        );

        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(task);
    }

    // Get task status and result
    @GetMapping("/tasks/{taskId}")
    public ResponseEntity<AgentTask> getTaskStatus(
            @PathVariable String taskId) {

        AgentTask task =
                taskExecutionService.getTaskById(taskId);

        return ResponseEntity.ok(task);
    }
}
