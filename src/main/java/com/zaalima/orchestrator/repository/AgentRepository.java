
package com.zaalima.orchestrator.repository;

import com.zaalima.orchestrator.entity.Agent;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Repository
public class AgentRepository {

    // Redis key prefixes and index.
    private static final String AGENT_KEY_PREFIX = "zaalima:agents:";
    private static final String AGENT_INDEX = "zaalima:agents:index";
    private static final String SLOT_KEY_PREFIX = "zaalima:agent-slots:";

    private final StringRedisTemplate redisTemplate;
    private final JsonMapper jsonMapper;

    // Atomically register a new agent.
    private static final DefaultRedisScript<Long> CREATE_AGENT_SCRIPT =
            new DefaultRedisScript<>(
                    """
                    -- Prevent duplicate agent registration.
                    if redis.call('EXISTS', KEYS[1]) == 1 then
                        return 0
                    end

                    -- Store the agent JSON.
                    redis.call('SET', KEYS[1], ARGV[1])

                    -- Initialize the shared task-slot counter.
                    redis.call('SET', KEYS[3], 0)

                    -- Add the agent ID to the registered-agent index.
                    redis.call('SADD', KEYS[2], ARGV[2])

                    return 1
                    """,
                    Long.class
            );

    // Atomically reserve a task slot only for an ACTIVE agent.
    private static final DefaultRedisScript<Long> RESERVE_SLOT_SCRIPT =
            new DefaultRedisScript<>(
                    """
                    -- Retrieve the agent record.
                    local agentJson = redis.call('GET', KEYS[1])

                    -- Return -1 if the agent does not exist.
                    if not agentJson then
                        return -1
                    end

                    -- Decode the agent JSON.
                    local agent = cjson.decode(agentJson)

                    -- Reject agents that are not ACTIVE.
                    if agent.status ~= 'ACTIVE' then
                        return -2
                    end

                    -- Read the current number of reserved slots.
                    local count = tonumber(redis.call('GET', KEYS[2]) or '0')

                    -- Read the maximum concurrent task limit.
                    local maximum = tonumber(ARGV[1])

                    -- Reject reservation if capacity is full.
                    if count >= maximum then
                        return 0
                    end

                    -- Atomically increment the slot counter.
                    redis.call('INCR', KEYS[2])

                    return 1
                    """,
                    Long.class
            );

    // Atomically release a task slot without going below zero.
    private static final DefaultRedisScript<Long> RELEASE_SLOT_SCRIPT =
            new DefaultRedisScript<>(
                    """
                    -- Read the current slot count.
                    local count = tonumber(redis.call('GET', KEYS[1]) or '0')

                    -- Prevent the counter from becoming negative.
                    if count <= 0 then
                        return 0
                    end

                    -- Release one reserved slot.
                    redis.call('DECR', KEYS[1])

                    return 1
                    """,
                    Long.class
            );

    // Constructor injection for Redis and Jackson.
    public AgentRepository(
            StringRedisTemplate redisTemplate,
            JsonMapper jsonMapper) {

        this.redisTemplate = redisTemplate;
        this.jsonMapper = jsonMapper;
    }

    // Save or update an existing agent.
    public Agent save(Agent agent) {

        try {
            String json = jsonMapper.writeValueAsString(agent);

            // Store the agent information in Redis.
            redisTemplate.opsForValue().set(
                    AGENT_KEY_PREFIX + agent.getAgentId(),
                    json
            );

            // Add the agent ID to the Redis index.
            redisTemplate.opsForSet().add(
                    AGENT_INDEX,
                    agent.getAgentId()
            );

            // Return the latest stored agent information.
            return findById(agent.getAgentId());

        } catch (JacksonException exception) {
            throw new IllegalStateException(
                    "Failed to serialize agent",
                    exception
            );
        }
    }

    // Atomically register an agent only if it does not already exist.
    public boolean createIfAbsent(Agent agent) {

        try {
            String json = jsonMapper.writeValueAsString(agent);

            Long result = redisTemplate.execute(
                    CREATE_AGENT_SCRIPT,
                    List.of(
                            AGENT_KEY_PREFIX + agent.getAgentId(),
                            AGENT_INDEX,
                            SLOT_KEY_PREFIX + agent.getAgentId()
                    ),
                    json,
                    agent.getAgentId()
            );

            return Long.valueOf(1L).equals(result);

        } catch (JacksonException exception) {
            throw new IllegalStateException(
                    "Failed to serialize agent",
                    exception
            );
        }
    }

    // Retrieve an agent and its current shared task count.
    public Agent findById(String agentId) {

        String json = redisTemplate.opsForValue().get(
                AGENT_KEY_PREFIX + agentId
        );

        if (json == null) {
            return null;
        }

        try {
            Agent agent = jsonMapper.readValue(json, Agent.class);

            // Read the shared task-slot counter from Redis.
            String count = redisTemplate.opsForValue().get(
                    SLOT_KEY_PREFIX + agentId
            );

            // Overlay the latest task count on the agent object.
            agent.setActiveTaskCount(
                    count == null ? 0 : Integer.parseInt(count)
            );

            return agent;

        } catch (JacksonException exception) {
            throw new IllegalStateException(
                    "Failed to deserialize agent: " + agentId,
                    exception
            );
        }
    }

    // Retrieve all registered agents.
    public Map<String, Agent> findAll() {

        Set<String> agentIds =
                redisTemplate.opsForSet().members(AGENT_INDEX);

        Map<String, Agent> agents = new HashMap<>();

        if (agentIds == null) {
            return agents;
        }

        // Retrieve each agent using its ID.
        for (String agentId : agentIds) {

            Agent agent = findById(agentId);

            if (agent != null) {
                agents.put(agentId, agent);
            }
        }

        return agents;
    }

    // Check whether an agent exists in Redis.
    public boolean existsById(String agentId) {

        return Boolean.TRUE.equals(
                redisTemplate.hasKey(
                        AGENT_KEY_PREFIX + agentId
                )
        );
    }

    // Atomically reserve an agent task slot.
    public boolean reserveTaskSlot(
            String agentId,
            int maxConcurrentTasks) {

        Long result = redisTemplate.execute(
                RESERVE_SLOT_SCRIPT,
                List.of(
                        AGENT_KEY_PREFIX + agentId,
                        SLOT_KEY_PREFIX + agentId
                ),
                String.valueOf(maxConcurrentTasks)
        );

        // True only when Redis successfully reserves a slot.
        return Long.valueOf(1L).equals(result);
    }

    // Atomically release an agent task slot.
    public boolean releaseTaskSlot(String agentId) {

        Long result = redisTemplate.execute(
                RELEASE_SLOT_SCRIPT,
                List.of(
                        SLOT_KEY_PREFIX + agentId
                )
        );

        // True only when Redis successfully releases a slot.
        return Long.valueOf(1L).equals(result);
    }
}
