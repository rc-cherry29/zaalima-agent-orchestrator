
package com.zaalima.orchestrator.messaging;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;

@Component
public class AgentEventPublisher {

    private static final String CHANNEL = "agent-events";

    private final StringRedisTemplate redisTemplate;
    private final JsonMapper jsonMapper;

    public AgentEventPublisher(
            StringRedisTemplate redisTemplate,
            JsonMapper jsonMapper) {
        this.redisTemplate = redisTemplate;
        this.jsonMapper = jsonMapper;
    }

    public void publishAgentRegistered(
            String agentId,
            String agentName,
            String endpoint) {

        AgentEvent event = new AgentEvent(
                "AGENT_REGISTERED",
                agentId,
                agentName,
                endpoint,
                Instant.now()
        );

        try {
            String message = jsonMapper.writeValueAsString(event);

            redisTemplate.convertAndSend(CHANNEL, message);

            System.out.println("Published Redis event: " + message);

        } catch (JacksonException exception) {
            throw new IllegalStateException(
                    "Failed to serialize agent registration event",
                    exception
            );
        }
    }

    public record AgentEvent(
            String eventType,
            String agentId,
            String agentName,
            String endpoint,
            Instant timestamp
    ) {}
}
