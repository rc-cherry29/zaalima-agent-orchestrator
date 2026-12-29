
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.exception.AgentNotFoundException;
import com.zaalima.orchestrator.exception.TaskNotFoundException;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class TaskExecutionService {

    private final AgentRepository agentRepository;
    private final TaskRepository taskRepository;
    private final ExecutorService virtualThreadExecutor;
    private final Semaphore taskSemaphore;
    private final DistributedLockService distributedLockService;
    private final LoadBalancerService loadBalancerService;

    // Remote client is injected into the production service.
    // Null is used only by the backward-compatible test constructors.
    private final RemoteAgentClient remoteAgentClient;

    // Tracks tasks executing inside this JVM.
    private final Map<String, Future<?>> taskFutures =
            new ConcurrentHashMap<>();

    // Releases the local concurrency permit exactly once.
    private final Map<String, Runnable> permitReleasers =
            new ConcurrentHashMap<>();

    // Releases the shared Redis agent slot exactly once.
    private final Map<String, Runnable> agentSlotReleasers =
            new ConcurrentHashMap<>();

    private static final int MIN_STRUCTURED_SUBTASKS = 3;
    private static final int MAX_STRUCTURED_SUBTASKS = 10_000;

    private final int structuredSubtaskCount;

    // Backward-compatible constructor for existing tests.
    public TaskExecutionService(
            AgentRepository agentRepository,
            TaskRepository taskRepository,
            @Qualifier("virtualThreadExecutor")
            ExecutorService virtualThreadExecutor,
            Semaphore taskSemaphore,
            DistributedLockService distributedLockService,
            LoadBalancerService loadBalancerService) {

        this(
                agentRepository,
                taskRepository,
                virtualThreadExecutor,
                taskSemaphore,
                distributedLockService,
                loadBalancerService,
                MIN_STRUCTURED_SUBTASKS,
                null
        );
    }

    // Backward-compatible constructor with configurable fan-out.
    public TaskExecutionService(
            AgentRepository agentRepository,
            TaskRepository taskRepository,
            @Qualifier("virtualThreadExecutor")
            ExecutorService virtualThreadExecutor,
            Semaphore taskSemaphore,
            DistributedLockService distributedLockService,
            LoadBalancerService loadBalancerService,
            int structuredSubtaskCount) {

        this(
                agentRepository,
                taskRepository,
                virtualThreadExecutor,
                taskSemaphore,
                distributedLockService,
                loadBalancerService,
                structuredSubtaskCount,
                null
        );
    }

    // Spring-managed production constructor.
    @Autowired
    public TaskExecutionService(
            AgentRepository agentRepository,
            TaskRepository taskRepository,
            @Qualifier("virtualThreadExecutor")
            ExecutorService virtualThreadExecutor,
            Semaphore taskSemaphore,
            DistributedLockService distributedLockService,
            LoadBalancerService loadBalancerService,
            RemoteAgentClient remoteAgentClient,
            @Value("${task.structured.subtask-count:3}")
            int structuredSubtaskCount) {

        this(
                agentRepository,
                taskRepository,
                virtualThreadExecutor,
                taskSemaphore,
                distributedLockService,
                loadBalancerService,
                structuredSubtaskCount,
                remoteAgentClient
        );
    }

    // Internal constructor used by the public constructors.
    private TaskExecutionService(
            AgentRepository agentRepository,
            TaskRepository taskRepository,
            ExecutorService virtualThreadExecutor,
            Semaphore taskSemaphore,
            DistributedLockService distributedLockService,
            LoadBalancerService loadBalancerService,
            int structuredSubtaskCount,
            RemoteAgentClient remoteAgentClient) {

        if (structuredSubtaskCount < MIN_STRUCTURED_SUBTASKS
                || structuredSubtaskCount > MAX_STRUCTURED_SUBTASKS) {

            throw new IllegalArgumentException(
                    "Structured subtask count must be between "
                            + MIN_STRUCTURED_SUBTASKS
                            + " and "
                            + MAX_STRUCTURED_SUBTASKS
            );
        }

        this.agentRepository = agentRepository;
        this.taskRepository = taskRepository;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.taskSemaphore = taskSemaphore;
        this.distributedLockService = distributedLockService;
        this.loadBalancerService = loadBalancerService;
        this.structuredSubtaskCount = structuredSubtaskCount;
        this.remoteAgentClient = remoteAgentClient;
    }

    // Automatically select an agent and submit a task.
    public AgentTask submitTaskAutomatically(
            String taskDescription,
            int executionDurationSeconds) {

        if (executionDurationSeconds <= 0) {
            throw new IllegalArgumentException(
                    "Execution duration must be positive"
            );
        }

        // Reserve a local concurrency permit.
        if (!taskSemaphore.tryAcquire()) {
            throw new ResponseStatusException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "Maximum concurrent task limit reached. Try again later."
            );
        }

        Agent selectedAgent;

        try {
            // Select and reserve an agent slot in Redis.
            selectedAgent =
                    loadBalancerService.selectAndReserveLeastUtilizedAgent();

        } catch (RuntimeException exception) {
            taskSemaphore.release();
            throw exception;
        }

        return submitReservedTask(
                selectedAgent,
                taskDescription,
                executionDurationSeconds
        );
    }

    // Atomically transition QUEUED -> RUNNING in Redis.
    private boolean persistRunning(AgentTask task) {

        boolean updated = taskRepository.transitionStatus(
                task.getTaskId(),
                TaskStatus.QUEUED,
                TaskStatus.RUNNING,
                null,
                null,
                null
        );

        if (updated) {
            task.markRunning();
        }

        return updated;
    }

    // Atomically transition RUNNING -> COMPLETED in Redis.
    private boolean persistCompleted(
            AgentTask task,
            String result) {

        LocalDateTime completedAt = LocalDateTime.now();

        boolean updated = taskRepository.transitionStatus(
                task.getTaskId(),
                TaskStatus.RUNNING,
                TaskStatus.COMPLETED,
                result,
                null,
                completedAt
        );

        if (updated) {
            task.markCompleted(result, completedAt);
        }

        return updated;
    }

    // Persist failure from either QUEUED or RUNNING.
    private boolean persistFailed(
            AgentTask task,
            String errorMessage) {

        TaskStatus currentStatus = task.getStatus();

        if (currentStatus != TaskStatus.QUEUED
                && currentStatus != TaskStatus.RUNNING) {
            return false;
        }

        LocalDateTime completedAt = LocalDateTime.now();

        boolean updated = taskRepository.transitionStatus(
                task.getTaskId(),
                currentStatus,
                TaskStatus.FAILED,
                null,
                errorMessage,
                completedAt
        );

        if (updated) {
            task.setResult(null);
            task.setErrorMessage(errorMessage);
            task.setCompletedAt(completedAt);
            task.setStatus(TaskStatus.FAILED);
        }

        return updated;
    }

    // Create and submit a task after its agent slot is reserved.
    private AgentTask submitReservedTask(
            Agent agent,
            String taskDescription,
            int executionDurationSeconds) {

        String taskId = UUID.randomUUID().toString();

        AgentTask task = new AgentTask(
                taskId,
                agent.getAgentId(),
                taskDescription,
                TaskStatus.QUEUED,
                LocalDateTime.now()
        );

        AtomicBoolean permitReleased = new AtomicBoolean(false);
        AtomicBoolean slotReleased = new AtomicBoolean(false);

        // Release the local semaphore exactly once.
        Runnable releasePermit = () -> {
            if (permitReleased.compareAndSet(false, true)) {
                taskSemaphore.release();
            }
        };

        // Release the shared Redis agent slot exactly once.
        Runnable releaseAgentSlot = () -> {
            if (slotReleased.compareAndSet(false, true)) {
                agentRepository.releaseTaskSlot(agent.getAgentId());
            }
        };

        permitReleasers.put(taskId, releasePermit);
        agentSlotReleasers.put(taskId, releaseAgentSlot);

        try {
            // Save the initial QUEUED state in Redis.
            taskRepository.save(task);

            FutureTask<Void> futureTask = new FutureTask<>(() -> {

                try {
                    executeTask(
                            task,
                            agent,
                            executionDurationSeconds
                    );

                } finally {

                    taskFutures.remove(taskId);

                    permitReleasers.remove(taskId);
                    agentSlotReleasers.remove(taskId);

                    releasePermit.run();
                    releaseAgentSlot.run();
                }

                return null;
            });

            taskFutures.put(taskId, futureTask);

            virtualThreadExecutor.execute(futureTask);

            return task;

        } catch (RuntimeException exception) {

            taskFutures.remove(taskId);
            permitReleasers.remove(taskId);
            agentSlotReleasers.remove(taskId);

            releasePermit.run();
            releaseAgentSlot.run();

            throw exception;
        }
    }

    // Backward-compatible submission method.
    public AgentTask submitTask(
            String agentId,
            String taskDescription) {

        return submitTask(agentId, taskDescription, 5);
    }

    // Submit a task to a specified agent.
    public AgentTask submitTask(
            String agentId,
            String taskDescription,
            int executionDurationSeconds) {

        Agent agent = agentRepository.findById(agentId);

        if (agent == null) {
            throw new AgentNotFoundException(
                    "Agent not found with ID: " + agentId
            );
        }

        if (executionDurationSeconds <= 0) {
            throw new IllegalArgumentException(
                    "Execution duration must be positive"
            );
        }

        // Acquire a local concurrency permit.
        if (!taskSemaphore.tryAcquire()) {
            throw new ResponseStatusException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "Maximum concurrent task limit reached. Try again later."
            );
        }

        // Atomically reserve the agent slot in Redis.
        if (!agentRepository.reserveTaskSlot(agentId, 10)) {

            taskSemaphore.release();

            throw new ResponseStatusException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "Agent has reached its maximum task capacity or is offline."
            );
        }

        return submitReservedTask(
                agent,
                taskDescription,
                executionDurationSeconds
        );
    }

    // Execute the parent task.
    private void executeTask(
            AgentTask task,
            Agent agent,
            int executionDurationSeconds) {

        long startTime = System.currentTimeMillis();

        String taskId = task.getTaskId();
        String ownerToken = UUID.randomUUID().toString();

        boolean lockAcquired = false;

        try {

            // 1. Acquire the Redis distributed lock.
            Duration lockDuration =
                    Duration.ofSeconds(executionDurationSeconds + 60L);

            lockAcquired = distributedLockService.acquireLock(
                    taskId,
                    ownerToken,
                    lockDuration
            );

            if (!lockAcquired) {

                persistFailed(
                        task,
                        "Task is already locked by another execution"
                );

                return;
            }

            // 2. Atomically transition the task to RUNNING.
            if (!persistRunning(task)) {

                System.out.println(
                        "Task could not transition to RUNNING: " + taskId
                );

                return;
            }

            System.out.println("\n========== TASK STARTED ==========");
            System.out.println("Task ID: " + taskId);
            System.out.println("Agent: " + agent.getAgentName());
            System.out.println("Parent Thread: " + Thread.currentThread());
            System.out.println(
                    "Parent is Virtual Thread: "
                            + Thread.currentThread().isVirtual()
            );

            String result;

            // 3. Production execution: send the task to a remote agent.
            if (remoteAgentClient != null) {

                result = executeRemoteTaskWithStructuredConcurrency(
                        task,
                        agent,
                        executionDurationSeconds
                );

            } else {

                // Backward-compatible path for existing structured
                // concurrency unit tests.
                result = executeStructuredSubtasks(
                        task,
                        executionDurationSeconds
                );
            }

            // 4. Atomically complete the parent task in Redis.
            if (!persistCompleted(task, result)) {

                System.out.println(
                        "Task completion was rejected by Redis: " + taskId
                );

                return;
            }

            long endTime = System.currentTimeMillis();

            System.out.println(
                    "Execution Duration: "
                            + (endTime - startTime) + " ms"
            );

            System.out.println(
                    "========== TASK COMPLETED =========="
            );

        } catch (InterruptedException exception) {

            // Handle interruption or cancellation.
            Thread.currentThread().interrupt();

            if (task.getStatus() != TaskStatus.CANCELLED) {
                persistFailed(
                        task,
                        "Task execution was interrupted"
                );
            }

            System.out.println(
                    "Task execution interrupted: " + taskId
            );

        } catch (ExecutionException exception) {

            // Handle local structured child task failure.
            Throwable cause = exception.getCause();

            String errorMessage =
                    cause != null && cause.getMessage() != null
                            ? cause.getMessage()
                            : "Structured child task failed";

            persistFailed(task, errorMessage);

            System.err.println(
                    "Structured task failed: " + taskId
            );

        } catch (TimeoutException exception) {

            // Handle structured execution timeout.
            persistFailed(
                    task,
                    remoteAgentClient != null
                            ? "Remote task execution timed out"
                            : "Task execution timed out after "
                            + executionDurationSeconds + " seconds"
            );

            System.err.println(
                    "Task timed out: " + taskId
            );

        } catch (Exception exception) {

            // Handle remote communication and unexpected failures.
            persistFailed(
                    task,
                    exception.getMessage() != null
                            ? exception.getMessage()
                            : "Unexpected task execution error"
            );

            System.err.println(
                    "Task failed: " + taskId
            );

            exception.printStackTrace();

        } finally {

            // Release the Redis lock owned by this execution.
            if (lockAcquired) {

                try {

                    boolean released =
                            distributedLockService.releaseLock(
                                    taskId,
                                    ownerToken
                            );

                    System.out.println(
                            "Redis lock released: " + released
                    );

                } catch (Exception exception) {

                    System.err.println(
                            "Redis lock release failed for task: " + taskId
                    );

                    exception.printStackTrace();
                }
            }
        }
    }

    // Execute remote HTTP dispatch inside a structured task scope.
    private String executeRemoteTaskWithStructuredConcurrency(
            AgentTask task,
            Agent agent,
            int executionDurationSeconds)
            throws InterruptedException,
            ExecutionException,
            TimeoutException {

        try (var scope =
                     new StructuredTaskScope.ShutdownOnFailure()) {

            StructuredTaskScope.Subtask<String> remoteTask =
                    scope.fork(() ->
                            executeRemoteTask(
                                    task,
                                    agent,
                                    executionDurationSeconds
                            )
                    );

            // Allow additional time for network communication.
            Instant deadline = Instant.now().plusSeconds(
                    executionDurationSeconds + 30L
            );

            scope.joinUntil(deadline);

            scope.throwIfFailed();

            return remoteTask.get();
        }
    }

    // Execute a task on the selected remote Agent Runtime.
    private String executeRemoteTask(
            AgentTask task,
            Agent agent,
            int executionDurationSeconds) {

        System.out.println("========== REMOTE AGENT EXECUTION ==========");
        System.out.println("Agent Name: " + agent.getAgentName());
        System.out.println("Agent Endpoint: " + agent.getEndpoint());

        RemoteAgentClient.RemoteTaskResponse response =
                remoteAgentClient.executeTask(
                        agent,
                        task.getTaskId(),
                        task.getTaskDescription(),
                        executionDurationSeconds
                );

        if (response == null) {
            throw new IllegalStateException(
                    "Remote agent returned an empty response"
            );
        }

        if (!"COMPLETED".equalsIgnoreCase(response.status())) {
            throw new IllegalStateException(
                    "Remote agent execution did not complete successfully. "
                            + "Status: " + response.status()
            );
        }

        if (response.result() == null) {
            throw new IllegalStateException(
                    "Remote agent returned a null task result"
            );
        }

        System.out.println(
                "Remote Agent Name: " + response.agentName()
        );

        System.out.println(
                "Remote Execution Time: "
                        + response.executionTimeMillis() + " ms"
        );

        System.out.println(
                "========== REMOTE EXECUTION SUCCESS =========="
        );

        return response.result();
    }

    // Execute the existing local structured concurrency workflow.
    private String executeStructuredSubtasks(
            AgentTask task,
            int executionDurationSeconds)
            throws InterruptedException,
            ExecutionException,
            TimeoutException {

        long totalMillis = executionDurationSeconds * 1000L;

        long childDurationMillis = Math.max(
                1L,
                totalMillis / structuredSubtaskCount
        );

        List<StructuredTaskScope.Subtask<String>> childTasks =
                new ArrayList<>();

        StringBuilder resultBuilder = new StringBuilder();

        System.out.println(
                "Configured Subtask Count: " + structuredSubtaskCount
        );

        // Start concurrent child tasks inside one structured scope.
        try (var scope =
                     new StructuredTaskScope.ShutdownOnFailure()) {

            for (int i = 0; i < structuredSubtaskCount; i++) {

                final int childIndex = i + 1;

                String subtaskName = switch (i) {
                    case 0 -> "DATA_COLLECTION";
                    case 1 -> "DATA_PROCESSING";
                    case 2 -> "RESULT_GENERATION";
                    default -> "PARALLEL_WORK_" + childIndex;
                };

                String subtaskResult = switch (i) {
                    case 0 -> "Collected input data for ";
                    case 1 -> "Processed data for ";
                    case 2 -> "Generated result for ";
                    default -> "Completed parallel work item "
                            + childIndex + " for ";
                };

                StructuredTaskScope.Subtask<String> childTask =
                        scope.fork(() ->
                                executeSubtask(
                                        subtaskName,
                                        childDurationMillis,
                                        subtaskResult
                                                + task.getTaskDescription()
                                )
                        );

                childTasks.add(childTask);
            }

            System.out.println(
                    "Total subtasks launched: " + childTasks.size()
            );

            Instant deadline = Instant.now()
                    .plusSeconds(executionDurationSeconds);

            scope.joinUntil(deadline);

            scope.throwIfFailed();

            for (StructuredTaskScope.Subtask<String> childTask
                    : childTasks) {

                if (resultBuilder.length() > 0) {
                    resultBuilder.append("\n");
                }

                resultBuilder.append(childTask.get());
            }
        }

        System.out.println(
                "Total Subtasks Completed: "
                        + childTasksCount(resultBuilder.toString())
        );

        return resultBuilder.toString();
    }

    // Count the number of child task results.
    private int childTasksCount(String result) {
        return result.isEmpty()
                ? 0
                : result.split("\n", -1).length;
    }

    // Execute an individual local child task.
    protected String executeSubtask(
            String subtaskName,
            long durationMillis,
            String result) throws InterruptedException {

        System.out.println(
                "[" + subtaskName + "] Started on: "
                        + Thread.currentThread()
        );

        System.out.println(
                "[" + subtaskName + "] Is Virtual Thread: "
                        + Thread.currentThread().isVirtual()
        );

        Thread.sleep(durationMillis);

        System.out.println(
                "[" + subtaskName + "] Completed"
        );

        return result;
    }

    // Cancel a task using an atomic Redis status transition.
    public boolean cancelTask(String taskId) {

        AgentTask task = getTaskById(taskId);

        // A Future is available only when this JVM owns the execution.
        Future<?> future = taskFutures.get(taskId);

        if (future == null) {
            return false;
        }

        // Redis atomically changes QUEUED/RUNNING to CANCELLED.
        TaskStatus previousStatus =
                taskRepository.cancelTask(taskId);

        if (previousStatus == null) {
            return false;
        }

        task.cancelAndGetPreviousStatus(LocalDateTime.now());

        // Interrupt the local execution.
        future.cancel(true);

        // Release the local semaphore permit.
        Runnable releasePermit = permitReleasers.remove(taskId);

        if (releasePermit != null) {
            releasePermit.run();
        }

        // Release the Redis agent slot.
        Runnable releaseAgentSlot = agentSlotReleasers.remove(taskId);

        if (releaseAgentSlot != null) {
            releaseAgentSlot.run();
        }

        taskFutures.remove(taskId, future);

        return true;
    }

    // Retrieve a task from Redis.
    public AgentTask getTaskById(String taskId) {

        AgentTask task = taskRepository.findById(taskId);

        if (task == null) {
            throw new TaskNotFoundException(
                    "Task not found with ID: " + taskId
            );
        }

        return task;
    }
}
