
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.exception.AgentNotFoundException;
import com.zaalima.orchestrator.exception.TaskNotFoundException;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import java.time.Instant;
import java.util.concurrent.TimeoutException;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class TaskExecutionService {



    private final AgentRepository agentRepository;
    private final TaskRepository taskRepository;
    private final ExecutorService virtualThreadExecutor;
    private final Semaphore taskSemaphore;
    private final DistributedLockService distributedLockService;
    private final LoadBalancerService loadBalancerService;
    private final Map<String, Future<?>> taskFutures =
            new ConcurrentHashMap<>();

    private final Map<String, Runnable> permitReleasers =
            new ConcurrentHashMap<>();

    private final Map<String, Runnable> agentSlotReleasers =
            new ConcurrentHashMap<>();

    public TaskExecutionService(
            AgentRepository agentRepository,
            TaskRepository taskRepository,
            @Qualifier("virtualThreadExecutor")
            ExecutorService virtualThreadExecutor,
            Semaphore taskSemaphore,
            DistributedLockService distributedLockService,
            LoadBalancerService loadBalancerService) {

        this.agentRepository = agentRepository;
        this.taskRepository = taskRepository;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.taskSemaphore = taskSemaphore;
        this.distributedLockService = distributedLockService;
        this.loadBalancerService = loadBalancerService;
    }



    public AgentTask submitTaskAutomatically(
            String taskDescription,
            int executionDurationSeconds) {

        if (executionDurationSeconds <= 0) {
            throw new IllegalArgumentException(
                    "Execution duration must be positive"
            );
        }

        if (!taskSemaphore.tryAcquire()) {
            throw new ResponseStatusException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "Maximum concurrent task limit reached. Try again later."
            );
        }

        Agent selectedAgent;

        try {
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

        Runnable releasePermit = () -> {
            if (permitReleased.compareAndSet(false, true)) {
                taskSemaphore.release();
            }
        };

        Runnable releaseAgentSlot = () -> {
            if (slotReleased.compareAndSet(false, true)) {
                agent.releaseTaskSlot();
            }
        };

        permitReleasers.put(taskId, releasePermit);
        agentSlotReleasers.put(taskId, releaseAgentSlot);

        try {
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



    // Backward-compatible submission method
    public AgentTask submitTask(
            String agentId,
            String taskDescription) {

        return submitTask(agentId, taskDescription, 5);
    }

    // Submit task with concurrency control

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

        if (!taskSemaphore.tryAcquire()) {
            throw new ResponseStatusException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "Maximum concurrent task limit reached. Try again later."
            );
        }

        if (!agent.tryReserveTaskSlot(10)) {
            taskSemaphore.release();

            throw new ResponseStatusException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "Agent has reached its maximum task capacity or is offline."
            );
        }

        try {
            return submitReservedTask(
                    agent,
                    taskDescription,
                    executionDurationSeconds
            );
        } catch (RuntimeException exception) {
            // submitReservedTask handles reservation cleanup on failure.
            throw exception;
        }
    }


    // Execute parent task using Structured Concurrency

    // Execute parent task using Structured Concurrency and Redis lock
    private void executeTask(
            AgentTask task,
            Agent agent,
            int executionDurationSeconds) {

        long startTime = System.currentTimeMillis();

        String taskId = task.getTaskId();
        String ownerToken = UUID.randomUUID().toString();

        boolean lockAcquired = false;

        try {
            // Acquire distributed lock before starting execution.
            // Extra 60 seconds is a safety margin for this simulated task.
            Duration lockDuration =
                    Duration.ofSeconds(executionDurationSeconds + 60L);

            lockAcquired = distributedLockService.acquireLock(
                    taskId,
                    ownerToken,
                    lockDuration
            );

            if (!lockAcquired) {
                task.markFailed(
                        "Task is already locked by another execution",
                        LocalDateTime.now()
                );
                return;
            }

            if (!task.markRunning()) {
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

            long totalMillis = executionDurationSeconds * 1000L;

            long collectionMillis = totalMillis / 3;
            long processingMillis = totalMillis / 3;
            long generationMillis =
                    totalMillis - collectionMillis - processingMillis;

            String result;

            try (var scope =
                         new StructuredTaskScope.ShutdownOnFailure()) {

                var collectionTask = scope.fork(() ->
                        executeSubtask(
                                "DATA_COLLECTION",
                                collectionMillis,
                                "Collected input data for "
                                        + task.getTaskDescription()
                        )
                );

                var processingTask = scope.fork(() ->
                        executeSubtask(
                                "DATA_PROCESSING",
                                processingMillis,
                                "Processed data for "
                                        + task.getTaskDescription()
                        )
                );

                var generationTask = scope.fork(() ->
                        executeSubtask(
                                "RESULT_GENERATION",
                                generationMillis,
                                "Generated result for "
                                        + task.getTaskDescription()
                        )
                );

                // Set the maximum execution deadline.
                Instant deadline = Instant.now()
                        .plusSeconds(executionDurationSeconds);

// Wait until all subtasks finish or the deadline expires.
                scope.joinUntil(deadline);

                scope.throwIfFailed();

                result = collectionTask.get()
                        + "\n" + processingTask.get()
                        + "\n" + generationTask.get();
            }

            task.markCompleted(
                    result,
                    LocalDateTime.now()
            );

            long endTime = System.currentTimeMillis();

            System.out.println(
                    "Execution Duration: "
                            + (endTime - startTime) + " ms"
            );

            System.out.println("========== TASK COMPLETED ==========");

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            if (task.getStatus() != TaskStatus.CANCELLED) {
                task.markFailed(
                        "Task execution was interrupted",
                        LocalDateTime.now()
                );
            }

            System.out.println(
                    "Task execution interrupted: " + taskId
            );

        } catch (ExecutionException exception) {

            Throwable cause = exception.getCause();

            String errorMessage =
                    cause != null && cause.getMessage() != null
                            ? cause.getMessage()
                            : "Structured child task failed";

            task.markFailed(
                    errorMessage,
                    LocalDateTime.now()
            );

            System.err.println(
                    "Structured task failed: " + taskId
            );

        } catch (TimeoutException exception) {

            task.markFailed(
                    "Task execution timed out after "
                            + executionDurationSeconds + " seconds",
                    LocalDateTime.now()
            );

            System.err.println(
                    "Task timed out: " + taskId
            );
        }catch (Exception exception) {

            task.markFailed(
                    exception.getMessage() != null
                            ? exception.getMessage()
                            : "Unexpected task execution error",
                    LocalDateTime.now()
            );

            System.err.println("Task failed: " + taskId);
            exception.printStackTrace();

        } finally {

            // Only the execution that owns the lock can release it.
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


    // Execute an individual child task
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

    // Cancel parent task and its structured children
    public boolean cancelTask(String taskId) {

        AgentTask task = getTaskById(taskId);

        Future<?> future = taskFutures.get(taskId);

        if (future == null) {
            return false;
        }

        TaskStatus previousStatus =
                task.cancelAndGetPreviousStatus(LocalDateTime.now());

        if (previousStatus == null) {
            return false;
        }

        future.cancel(true);


        Runnable releasePermit = permitReleasers.remove(taskId);

        if (releasePermit != null) {
            releasePermit.run();
        }

        Runnable releaseAgentSlot = agentSlotReleasers.remove(taskId);

        if (releaseAgentSlot != null) {
            releaseAgentSlot.run();
        }

        taskFutures.remove(taskId, future);

        return true;

    }

    // Retrieve task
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
