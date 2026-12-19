
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.repository.AgentRepository;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class LoadBalancerServiceTest {

    private AgentRepository agentRepository;
    private LoadBalancerService loadBalancerService;

    @BeforeEach
    void setUp() {
        agentRepository = mock(AgentRepository.class);
        loadBalancerService =
                new LoadBalancerService(agentRepository);
    }

    @Test
    void shouldSelectLeastUtilizedAgent() {

        Agent agentA = new Agent(
                "A1", "Agent A", AgentStatus.ACTIVE,
                "http://localhost:9001"
        );

        Agent agentB = new Agent(
                "B1", "Agent B", AgentStatus.ACTIVE,
                "http://localhost:9002"
        );

        Agent agentC = new Agent(
                "C1", "Agent C", AgentStatus.ACTIVE,
                "http://localhost:9003"
        );

        agentA.setCpuUtilization(80);
        agentA.setMemoryUtilization(70);
        agentA.setActiveTaskCount(8);

        agentB.setCpuUtilization(30);
        agentB.setMemoryUtilization(40);
        agentB.setActiveTaskCount(2);

        agentC.setCpuUtilization(50);
        agentC.setMemoryUtilization(60);
        agentC.setActiveTaskCount(5);

        when(agentRepository.findAll()).thenReturn(
                java.util.Map.of(
                        "A1", agentA,
                        "B1", agentB,
                        "C1", agentC
                )
        );

        Agent selected =
                loadBalancerService.selectLeastUtilizedAgent();

        assertEquals("B1", selected.getAgentId());
    }

    @Test
    void shouldIgnoreOfflineAgents() {

        Agent offlineAgent = new Agent(
                "A1", "Offline Agent", AgentStatus.OFFLINE,
                "http://localhost:9001"
        );

        Agent activeAgent = new Agent(
                "B1", "Active Agent", AgentStatus.ACTIVE,
                "http://localhost:9002"
        );

        offlineAgent.setCpuUtilization(5);
        activeAgent.setCpuUtilization(50);

        when(agentRepository.findAll()).thenReturn(
                java.util.Map.of(
                        "A1", offlineAgent,
                        "B1", activeAgent
                )
        );

        Agent selected =
                loadBalancerService.selectLeastUtilizedAgent();

        assertEquals("B1", selected.getAgentId());
    }

    @Test
    void shouldIgnoreNodesAtMaximumCapacity() {

        Agent fullAgent = new Agent(
                "A1", "Full Agent", AgentStatus.ACTIVE,
                "http://localhost:9001"
        );

        Agent availableAgent = new Agent(
                "B1", "Available Agent", AgentStatus.ACTIVE,
                "http://localhost:9002"
        );

        fullAgent.setActiveTaskCount(10);
        availableAgent.setActiveTaskCount(2);

        when(agentRepository.findAll()).thenReturn(
                java.util.Map.of(
                        "A1", fullAgent,
                        "B1", availableAgent
                )
        );

        Agent selected =
                loadBalancerService.selectLeastUtilizedAgent();

        assertEquals("B1", selected.getAgentId());
    }

    @Test
    void shouldThrowExceptionWhenNoAgentIsAvailable() {

        when(agentRepository.findAll())
                .thenReturn(java.util.Map.of());

        assertThrows(
                IllegalStateException.class,
                () -> loadBalancerService.selectLeastUtilizedAgent()
        );
    }

    @Test
    void shouldCalculateCorrectUtilizationScore() {

        Agent agent = new Agent(
                "A1", "Test Agent", AgentStatus.ACTIVE,
                "http://localhost:9001"
        );

        agent.setCpuUtilization(40);
        agent.setMemoryUtilization(50);
        agent.setActiveTaskCount(2);

        double score =
                loadBalancerService.calculateUtilizationScore(agent);

        assertEquals(39.0, score, 0.001);
    }
}
