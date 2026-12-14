
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.exception.AgentNotFoundException;
import com.zaalima.orchestrator.exception.TaskNotFoundException;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class TaskExecutionService {

    private final AgentRepository agentRepository;
    private final TaskRepository taskRepository;
    private final ExecutorService virtualThreadExecutor;
    private final Semaphore taskSemaphore;

    private final Map<String, Future<?>> taskFutures =
            new ConcurrentHashMap<>();

    private final Map<String, Runnable> permitReleasers =
            new ConcurrentHashMap<>();
    public TaskExecutionService(
            AgentRepository agentRepository,
            TaskRepository taskRepository,
            @Qualifier("virtualThreadExecutor")
            ExecutorService virtualThreadExecutor,
            Semaphore taskSemaphore) {

        this.agentRepository = agentRepository;
        this.taskRepository = taskRepository;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.taskSemaphore = taskSemaphore;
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

        // Reject immediately if no concurrency permit is available
        if (!taskSemaphore.tryAcquire()) {
            throw new ResponseStatusException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "Maximum concurrent task limit reached. Try again later."
            );
        }

        String taskId = UUID.randomUUID().toString();

        AgentTask task = new AgentTask(
                taskId,
                agentId,
                taskDescription,
                TaskStatus.QUEUED,
                LocalDateTime.now()
        );

        // Ensure the permit is released only once
        AtomicBoolean permitReleased = new AtomicBoolean(false);

        Runnable releasePermit = () -> {
            if (permitReleased.compareAndSet(false, true)) {
                taskSemaphore.release();
            }
        };
        permitReleasers.put(taskId, releasePermit);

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
                    releasePermit.run();
                }

                return null;
            });

            taskFutures.put(taskId, futureTask);

            virtualThreadExecutor.execute(futureTask);

            return task;

        } catch (RuntimeException exception) {
            taskFutures.remove(taskId);
            releasePermit.run();
            throw exception;
        }
    }

    // Execute task in a virtual thread
    private void executeTask(
            AgentTask task,
            Agent agent,
            int executionDurationSeconds) {

        long startTime = System.currentTimeMillis();

        try {
            if (!task.markRunning()) {
                return;
            }

            System.out.println("\n========== TASK STARTED ==========");
            System.out.println("Task ID: " + task.getTaskId());
            System.out.println("Agent: " + agent.getAgentName());
            System.out.println("Thread: " + Thread.currentThread());
            System.out.println(
                    "Is Virtual Thread: "
                            + Thread.currentThread().isVirtual()
            );

            Thread.sleep(executionDurationSeconds * 1000L);

            String result = "Task completed successfully by "
                    + agent.getAgentName()
                    + ". Task: " + task.getTaskDescription();

            task.markCompleted(result, LocalDateTime.now());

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
                    "Task execution interrupted: " + task.getTaskId()
            );

        } catch (Exception exception) {

            task.markFailed(
                    exception.getMessage() != null
                            ? exception.getMessage()
                            : "Unexpected task execution error",
                    LocalDateTime.now()
            );

            System.err.println("Task failed: " + task.getTaskId());
            exception.printStackTrace();
        }
    }

    // Cancel task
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
