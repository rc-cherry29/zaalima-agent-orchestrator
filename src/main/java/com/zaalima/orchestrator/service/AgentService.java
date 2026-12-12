
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.dto.AgentDTO;
import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.exception.AgentAlreadyExistsException;
import com.zaalima.orchestrator.exception.AgentNotFoundException;
import com.zaalima.orchestrator.repository.AgentRepository;

import org.springframework.stereotype.Service;

import java.util.Map;

@Service
public class AgentService {

    private final AgentRepository agentRepository;

    public AgentService(AgentRepository agentRepository) {
        this.agentRepository = agentRepository;
    }

    // Register a new agent
    public Agent registerAgent(AgentDTO agentDTO) {

        if (agentRepository.existsById(agentDTO.getAgentId())) {
            throw new AgentAlreadyExistsException(
                    "Agent already exists with ID: "
                            + agentDTO.getAgentId()
            );
        }

        Agent agent = new Agent(
                agentDTO.getAgentId(),
                agentDTO.getAgentName(),
                AgentStatus.ACTIVE,
                agentDTO.getEndpoint()
        );

        return agentRepository.save(agent);
    }

    // Get an agent by ID
    public Agent getAgentById(String agentId) {

        Agent agent = agentRepository.findById(agentId);

        if (agent == null) {
            throw new AgentNotFoundException(
                    "Agent not found with ID: " + agentId
            );
        }

        return agent;
    }

    // Get all registered agents
    public Map<String, Agent> getAllAgents() {
        return agentRepository.findAll();
    }
}
