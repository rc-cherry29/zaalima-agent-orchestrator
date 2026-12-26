
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.dto.AgentDTO;
import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.exception.AgentAlreadyExistsException;
import com.zaalima.orchestrator.exception.AgentNotFoundException;
import com.zaalima.orchestrator.messaging.AgentEventPublisher;
import com.zaalima.orchestrator.repository.AgentRepository;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

@Service
public class AgentService {

    private final AgentRepository agentRepository;
    private final ExecutorService virtualThreadExecutor;
    private final AgentEventPublisher agentEventPublisher;

    public AgentService(
            AgentRepository agentRepository,
            @Qualifier("virtualThreadExecutor")
            ExecutorService virtualThreadExecutor,
            AgentEventPublisher agentEventPublisher) {

        this.agentRepository = agentRepository;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.agentEventPublisher = agentEventPublisher;
    }

    // Register a new agent atomically in Redis.
    public Agent registerAgent(AgentDTO agentDTO) {

        Agent agent = new Agent(
                agentDTO.getAgentId(),
                agentDTO.getAgentName(),
                AgentStatus.ACTIVE,
                agentDTO.getEndpoint()
        );

        // Redis Lua script ensures only one instance can register this ID.
        boolean created = agentRepository.createIfAbsent(agent);

        if (!created) {
            throw new AgentAlreadyExistsException(
                    "Agent already exists with ID: "
                            + agentDTO.getAgentId()
            );
        }

        // Publish registration event after successful registration.
        agentEventPublisher.publishAgentRegistered(
                agent.getAgentId(),
                agent.getAgentName(),
                agent.getEndpoint()
        );

        return agent;
    }

    // Retrieve an agent by ID.
    public Agent getAgentById(String agentId) {

        Agent agent = agentRepository.findById(agentId);

        if (agent == null) {
            throw new AgentNotFoundException(
                    "Agent not found with ID: " + agentId
            );
        }

        return agent;
    }

    // Retrieve all registered agents.
    public Map<String, Agent> getAllAgents() {
        return agentRepository.findAll();
    }

    // Execute an agent task using a virtual thread.
    public CompletableFuture<String> executeTask(
            String agentId,
            String taskDescription) {

        Agent agent = getAgentById(agentId);

        return CompletableFuture.supplyAsync(() -> {

            System.out.println(
                    "Agent " + agent.getAgentName()
                            + " started task: " + taskDescription
            );

            System.out.println(
                    "Executing on virtual thread: "
                            + Thread.currentThread().isVirtual()
            );

            try {
                Thread.sleep(3000);

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new RuntimeException(
                        "Agent task was interrupted",
                        exception
                );
            }

            return "Agent " + agent.getAgentName()
                    + " completed task: " + taskDescription;

        }, virtualThreadExecutor);
    }
}
