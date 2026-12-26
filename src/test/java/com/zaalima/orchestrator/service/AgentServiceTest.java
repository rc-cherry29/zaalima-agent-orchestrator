
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.dto.AgentDTO;
import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.exception.AgentAlreadyExistsException;
import com.zaalima.orchestrator.exception.AgentNotFoundException;
import com.zaalima.orchestrator.messaging.AgentEventPublisher;
import com.zaalima.orchestrator.repository.AgentRepository;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class AgentServiceTest {

    @Mock
    private AgentRepository agentRepository;

    @Mock
    private AgentEventPublisher agentEventPublisher;

    @InjectMocks
    private AgentService agentService;

    @Test
    void testSuccessfulAgentRegistration() {

        AgentDTO agentDTO = new AgentDTO(
                "AGENT101",
                "ResearchAgent",
                "http://localhost:9101"
        );

        // Simulate successful atomic Redis registration.
        when(agentRepository.createIfAbsent(any(Agent.class)))
                .thenReturn(true);

        Agent result = agentService.registerAgent(agentDTO);

        assertNotNull(result);
        assertEquals("AGENT101", result.getAgentId());
        assertEquals("ResearchAgent", result.getAgentName());
        assertEquals(AgentStatus.ACTIVE, result.getStatus());

        assertEquals(
                "http://localhost:9101",
                result.getEndpoint()
        );

        // Verify that atomic registration was called.
        verify(agentRepository).createIfAbsent(any(Agent.class));

        // Verify that the registration event was published.
        verify(agentEventPublisher).publishAgentRegistered(
                "AGENT101",
                "ResearchAgent",
                "http://localhost:9101"
        );
    }

    @Test
    void testDuplicateAgentRegistration() {

        AgentDTO agentDTO = new AgentDTO(
                "AGENT101",
                "ResearchAgent",
                "http://localhost:9101"
        );

        // Simulate Redis rejecting an existing agent ID.
        when(agentRepository.createIfAbsent(any(Agent.class)))
                .thenReturn(false);

        AgentAlreadyExistsException exception =
                assertThrows(
                        AgentAlreadyExistsException.class,
                        () -> agentService.registerAgent(agentDTO)
                );

        assertEquals(
                "Agent already exists with ID: AGENT101",
                exception.getMessage()
        );

        verify(agentRepository).createIfAbsent(any(Agent.class));

        // No event should be published for duplicate registration.
        verify(agentEventPublisher, never())
                .publishAgentRegistered(
                        anyString(),
                        anyString(),
                        anyString()
                );
    }

    @Test
    void testAgentNotFound() {

        when(agentRepository.findById("AGENT999"))
                .thenReturn(null);

        AgentNotFoundException exception =
                assertThrows(
                        AgentNotFoundException.class,
                        () -> agentService.getAgentById("AGENT999")
                );

        assertEquals(
                "Agent not found with ID: AGENT999",
                exception.getMessage()
        );

        verify(agentRepository).findById("AGENT999");
    }
}
