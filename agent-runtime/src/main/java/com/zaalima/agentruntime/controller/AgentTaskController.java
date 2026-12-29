package com.zaalima.agentruntime.controller;

import com.zaalima.agentruntime.dto.TaskExecutionRequest;
import com.zaalima.agentruntime.dto.TaskExecutionResponse;
import com.zaalima.agentruntime.service.AgentTaskService;

import jakarta.validation.Valid;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/agent/tasks")
public class AgentTaskController {

    private final AgentTaskService agentTaskService;

    public AgentTaskController(AgentTaskService agentTaskService) {
        this.agentTaskService = agentTaskService;
    }

    // Receive and execute a task sent by the orchestrator.
    @PostMapping("/execute")
    public ResponseEntity<TaskExecutionResponse> executeTask(
            @Valid @RequestBody TaskExecutionRequest request) {

        TaskExecutionResponse response =
                agentTaskService.executeTask(request);

        return ResponseEntity.ok(response);
    }
}