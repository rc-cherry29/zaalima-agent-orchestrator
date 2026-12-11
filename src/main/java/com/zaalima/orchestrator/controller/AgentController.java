
package com.zaalima.orchestrator.controller;

import com.zaalima.orchestrator.dto.AgentDTO;
import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.service.AgentService;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/agents")
public class AgentController {

    private final AgentService agentService;

    // Constructor injection
    public AgentController(AgentService agentService) {
        this.agentService = agentService;
    }

    // Register a new agent
    @PostMapping
    public ResponseEntity<Agent> registerAgent(
            @RequestBody AgentDTO agentDTO) {

        Agent registeredAgent =
                agentService.registerAgent(agentDTO);

        return new ResponseEntity<>(
                registeredAgent,
                HttpStatus.CREATED
        );
    }

    // Get agent by ID
    @GetMapping("/{agentId}")
    public ResponseEntity<Agent> getAgentById(
            @PathVariable String agentId) {

        Agent agent = agentService.getAgentById(agentId);

        return ResponseEntity.ok(agent);
    }

    // Get all agents
    @GetMapping
    public ResponseEntity<Map<String, Agent>> getAllAgents() {

        return ResponseEntity.ok(
                agentService.getAllAgents()
        );
    }
}
