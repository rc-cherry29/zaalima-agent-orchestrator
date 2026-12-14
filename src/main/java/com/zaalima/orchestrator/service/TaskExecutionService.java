
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.exception.AgentNotFoundException;
import com.zaalima.orchestrator.exception.TaskNotFoundException;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;

@Service
public class TaskExecutionService {

    private final AgentRepository agentRepository;
    private final TaskRepository taskRepository;
    private final ExecutorService virtualThreadExecutor;

    private final Map<String, Future<?>> taskFutures =
            new ConcurrentHashMap<>();

    public TaskExecutionService(
            AgentRepository agentRepository,
            TaskRepository taskRepository,
            @Qualifier("virtualThreadExecutor")
            ExecutorService virtualThreadExecutor) {

        this.agentRepository = agentRepository;
        this.taskRepository = taskRepository;
        this.virtualThreadExecutor = virtualThreadExecutor;
    }

    // Backward-compatible submission method
    public AgentTask submitTask(
            String agentId,
            String taskDescription) {

        return submitTask(agentId, taskDescription, 5);
    }

    // Submit task with configurable execution duration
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

        String taskId = UUID.randomUUID().toString();

        AgentTask task = new AgentTask(
                taskId,
                agentId,
                taskDescription,
                TaskStatus.QUEUED,
                LocalDateTime.now()
        );

        taskRepository.save(task);

        FutureTask<Void> futureTask = new FutureTask<>(() -> {

            try {
                executeTask(task, agent, executionDurationSeconds);
            } finally {
                taskFutures.remove(taskId);
            }

            return null;
        });

        taskFutures.put(taskId, futureTask);

        virtualThreadExecutor.execute(futureTask);

        return task;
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
            System.out.println("Start Time: " + LocalDateTime.now());
            System.out.println("Execution Duration: "
                    + executionDurationSeconds + " seconds");
            System.out.println("Thread: " + Thread.currentThread());
            System.out.println("Is Virtual Thread: "
                    + Thread.currentThread().isVirtual());

            Thread.sleep(executionDurationSeconds * 1000L);

            String result = "Task completed successfully by "
                    + agent.getAgentName()
                    + ". Task: " + task.getTaskDescription();

            task.markCompleted(result, LocalDateTime.now());

            long endTime = System.currentTimeMillis();

            System.out.println("Execution Duration: "
                    + (endTime - startTime) + " ms");
            System.out.println("========== TASK COMPLETED ==========\n");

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

        System.out.println("========== CANCELLATION REQUEST ==========");
        System.out.println("Task ID: " + taskId);
        System.out.println("Current Status: " + task.getStatus());

        Future<?> future = taskFutures.get(taskId);

        System.out.println("Future Found: " + (future != null));

        if (future == null) {
            System.out.println("Cancellation failed: Future not found");
            return false;
        }

        boolean cancelled = task.markCancelled(LocalDateTime.now());

        System.out.println("Status Update Successful: " + cancelled);

        if (!cancelled) {
            return false;
        }

        boolean interrupted = future.cancel(true);

        System.out.println("Future Interrupt Requested: " + interrupted);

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
