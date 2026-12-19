
package com.zaalima.orchestrator.controller;

import com.zaalima.orchestrator.dto.TaskRequestDTO;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.service.TaskExecutionService;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/agents")
public class TaskController {

    private final TaskExecutionService taskExecutionService;

    public TaskController(TaskExecutionService taskExecutionService) {
        this.taskExecutionService = taskExecutionService;
    }

    // Submit task to a manually selected agent
    @PostMapping("/{agentId}/tasks")
    public ResponseEntity<AgentTask> submitTask(
            @PathVariable String agentId,
            @Valid @RequestBody TaskRequestDTO request) {

        AgentTask task = taskExecutionService.submitTask(
                agentId,
                request.getTaskDescription(),
                request.getExecutionDurationSeconds()
        );

        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(task);
    }

    // Automatically select the least-utilized agent
    @PostMapping("/tasks/auto")
    public ResponseEntity<AgentTask> submitTaskAutomatically(
            @Valid @RequestBody TaskRequestDTO request) {

        AgentTask task =
                taskExecutionService.submitTaskAutomatically(
                        request.getTaskDescription(),
                        request.getExecutionDurationSeconds()
                );

        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(task);
    }

    // Retrieve task status
    @GetMapping("/tasks/{taskId}")
    public ResponseEntity<AgentTask> getTaskStatus(
            @PathVariable String taskId) {

        AgentTask task =
                taskExecutionService.getTaskById(taskId);

        return ResponseEntity.ok(task);
    }

    // Cancel task
    @DeleteMapping("/tasks/{taskId}")
    public ResponseEntity<String> cancelTask(
            @PathVariable String taskId) {

        boolean cancelled =
                taskExecutionService.cancelTask(taskId);

        if (cancelled) {
            return ResponseEntity.ok(
                    "Task cancelled successfully"
            );
        }

        return ResponseEntity
                .status(HttpStatus.CONFLICT)
                .body(
                        "Task cannot be cancelled. "
                                + "It may already be completed or cancelled."
                );
    }
}
