
package com.zaalima.orchestrator.repository;

import com.zaalima.orchestrator.entity.Agent;
import org.springframework.stereotype.Repository;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Repository
public class AgentRepository {

    private final Map<String, Agent> agents =
            new ConcurrentHashMap<>();

    // Save an agent
    public Agent save(Agent agent) {
        agents.put(agent.getAgentId(), agent);
        return agent;
    }

    // Find an agent by ID
    public Agent findById(String agentId) {
        return agents.get(agentId);
    }

    // Get all registered agents
    public Map<String, Agent> findAll() {
        return agents;
    }

    // Check whether an agent exists
    public boolean existsById(String agentId) {
        return agents.containsKey(agentId);
    }
}
