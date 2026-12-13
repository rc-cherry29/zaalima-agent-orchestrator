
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

    @PostMapping("/{agentId}/tasks")
    public ResponseEntity<AgentTask> submitTask(
            @PathVariable String agentId,
            @Valid @RequestBody TaskRequestDTO request) {

        AgentTask task = taskExecutionService.submitTask(
                agentId,
                request.getTaskDescription()
        );

        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(task);
    }

    @GetMapping("/tasks/{taskId}")
    public ResponseEntity<AgentTask> getTaskStatus(
            @PathVariable String taskId) {

        AgentTask task = taskExecutionService.getTaskById(taskId);

        return ResponseEntity.ok(task);
    }
}
