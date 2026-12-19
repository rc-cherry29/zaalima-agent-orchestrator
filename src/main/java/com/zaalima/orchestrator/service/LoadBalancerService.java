
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.NodeMetrics;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.repository.AgentRepository;

import org.springframework.stereotype.Service;

import java.util.Comparator;
import java.util.Map;

@Service
public class LoadBalancerService {

    private static final int MAX_CONCURRENT_TASKS_PER_NODE = 10;

    private final AgentRepository agentRepository;

    public LoadBalancerService(AgentRepository agentRepository) {
        this.agentRepository = agentRepository;
    }

    // Select the least-utilized agent without reserving a slot.
    public Agent selectLeastUtilizedAgent() {

        return agentRepository.findAll().values().stream()
                .filter(agent -> agent.getStatus() != AgentStatus.OFFLINE)
                .filter(agent -> agent.getActiveTaskCount()
                        < MAX_CONCURRENT_TASKS_PER_NODE)
                .min(Comparator.comparingDouble(
                        this::calculateUtilizationScore))
                .orElseThrow(() ->
                        new IllegalStateException(
                                "No available agent node found"));
    }

    // Select an agent and atomically reserve its task slot.
    public Agent selectAndReserveLeastUtilizedAgent() {

        return agentRepository.findAll().values().stream()
                .filter(agent -> agent.getStatus() != AgentStatus.OFFLINE)
                .sorted(Comparator.comparingDouble(
                        this::calculateUtilizationScore))
                .filter(agent -> agent.tryReserveTaskSlot(
                        MAX_CONCURRENT_TASKS_PER_NODE))
                .findFirst()
                .orElseThrow(() ->
                        new IllegalStateException(
                                "No available agent node found"));
    }

    // Calculate weighted utilization score.
    public double calculateUtilizationScore(Agent agent) {

        NodeMetrics metrics = new NodeMetrics(
                agent.getCpuUtilization(),
                agent.getMemoryUtilization(),
                agent.getActiveTaskCount(),
                MAX_CONCURRENT_TASKS_PER_NODE
        );

        return metrics.calculateUtilizationScore();
    }

    // Update simulated node metrics.
    public void updateNodeMetrics(
            String agentId,
            double cpuUtilization,
            double memoryUtilization,
            int activeTaskCount) {

        Agent agent = agentRepository.findById(agentId);

        if (agent == null) {
            throw new IllegalArgumentException(
                    "Agent not found: " + agentId);
        }

        agent.setCpuUtilization(cpuUtilization);
        agent.setMemoryUtilization(memoryUtilization);
        agent.setActiveTaskCount(activeTaskCount);
    }

    public Map<String, Agent> getAllNodeMetrics() {
        return agentRepository.findAll();
    }
}
