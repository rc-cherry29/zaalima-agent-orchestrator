
package com.zaalima.orchestrator.repository;

import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.TaskStatus;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Repository
public class TaskRepository {

    // Redis key prefix for individual task records.
    private static final String TASK_KEY_PREFIX =
            "zaalima:tasks:";

    // Redis set containing all registered task IDs.
    private static final String TASK_INDEX =
            "zaalima:tasks:index";

    private final StringRedisTemplate redisTemplate;
    private final JsonMapper jsonMapper;

    /*
     * Atomically transition a task from its expected status
     * to a new status.
     *
     * Return values:
     *  1 = transition successful
     *  0 = current status did not match
     * -1 = task does not exist
     */
    private static final DefaultRedisScript<Long> TRANSITION_SCRIPT =
            new DefaultRedisScript<>(
                    """
                    local json = redis.call('GET', KEYS[1])

                    if not json then
                        return -1
                    end

                    local task = cjson.decode(json)

                    if task.status ~= ARGV[1] then
                        return 0
                    end

                    task.status = ARGV[2]

                    if ARGV[2] == 'COMPLETED' then
                        task.result = ARGV[3]
                        task.errorMessage = cjson.null
                        task.completedAt = ARGV[5]

                    elseif ARGV[2] == 'FAILED' then
                        task.result = cjson.null
                        task.errorMessage = ARGV[4]
                        task.completedAt = ARGV[5]
                    end

                    redis.call('SET', KEYS[1], cjson.encode(task))

                    return 1
                    """,
                    Long.class
            );

    /*
     * Atomically cancel a task.
     *
     * Cancellation is allowed only from QUEUED or RUNNING.
     *
     * Returns the previous status:
     * QUEUED or RUNNING = cancellation successful
     * empty string = task missing or already terminal
     */
    private static final DefaultRedisScript<String> CANCEL_SCRIPT =
            new DefaultRedisScript<>(
                    """
                    local json = redis.call('GET', KEYS[1])

                    if not json then
                        return ''
                    end

                    local task = cjson.decode(json)
                    local previousStatus = task.status

                    if previousStatus ~= 'QUEUED'
                        and previousStatus ~= 'RUNNING' then
                        return ''
                    end

                    task.status = 'CANCELLED'
                    task.result = cjson.null
                    task.errorMessage = 'Task was cancelled'
                    task.completedAt = ARGV[1]

                    redis.call('SET', KEYS[1], cjson.encode(task))

                    return previousStatus
                    """,
                    String.class
            );

    // Constructor injection for Redis and Jackson.
    public TaskRepository(
            StringRedisTemplate redisTemplate,
            JsonMapper jsonMapper) {

        this.redisTemplate = redisTemplate;
        this.jsonMapper = jsonMapper;
    }

    // Save or update a task in Redis.
    public AgentTask save(AgentTask task) {

        try {

            String json = jsonMapper.writeValueAsString(task);

            redisTemplate.opsForValue().set(
                    TASK_KEY_PREFIX + task.getTaskId(),
                    json
            );

            redisTemplate.opsForSet().add(
                    TASK_INDEX,
                    task.getTaskId()
            );

            return task;

        } catch (JacksonException exception) {

            throw new IllegalStateException(
                    "Failed to serialize task: " + task.getTaskId(),
                    exception
            );
        }
    }

    // Find a task using its unique task ID.
    public AgentTask findById(String taskId) {

        String json = redisTemplate.opsForValue().get(
                TASK_KEY_PREFIX + taskId
        );

        if (json == null) {
            return null;
        }

        try {

            return jsonMapper.readValue(
                    json,
                    AgentTask.class
            );

        } catch (JacksonException exception) {

            throw new IllegalStateException(
                    "Failed to deserialize task: " + taskId,
                    exception
            );
        }
    }

    // Retrieve all registered tasks from Redis.
    public Map<String, AgentTask> findAll() {

        Set<String> taskIds =
                redisTemplate.opsForSet().members(TASK_INDEX);

        Map<String, AgentTask> tasks = new HashMap<>();

        if (taskIds == null) {
            return tasks;
        }

        for (String taskId : taskIds) {

            AgentTask task = findById(taskId);

            if (task != null) {
                tasks.put(taskId, task);
            }
        }

        return tasks;
    }

    // Check whether a task exists in Redis.
    public boolean existsById(String taskId) {

        return Boolean.TRUE.equals(
                redisTemplate.hasKey(
                        TASK_KEY_PREFIX + taskId
                )
        );
    }

    // Atomically transition a task between lifecycle states.
    public boolean transitionStatus(
            String taskId,
            TaskStatus expectedStatus,
            TaskStatus newStatus,
            String result,
            String errorMessage,
            LocalDateTime completedAt) {

        Long response = redisTemplate.execute(
                TRANSITION_SCRIPT,
                List.of(TASK_KEY_PREFIX + taskId),
                expectedStatus.name(),
                newStatus.name(),
                result == null ? "" : result,
                errorMessage == null ? "" : errorMessage,
                completedAt == null ? "" : completedAt.toString()
        );

        return Long.valueOf(1L).equals(response);
    }

    // Atomically cancel a queued or running task.
    public TaskStatus cancelTask(String taskId) {

        String previousStatus = redisTemplate.execute(
                CANCEL_SCRIPT,
                List.of(TASK_KEY_PREFIX + taskId),
                LocalDateTime.now().toString()
        );

        if (previousStatus == null || previousStatus.isEmpty()) {
            return null;
        }

        return TaskStatus.valueOf(previousStatus);
    }
}
