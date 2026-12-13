
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.exception.TaskNotFoundException;
import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.exception.AgentNotFoundException;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.ExecutorService;

@Service
public class TaskExecutionService {

    private final AgentRepository agentRepository;
    private final TaskRepository taskRepository;
    private final ExecutorService virtualThreadExecutor;

    public TaskExecutionService(
            AgentRepository agentRepository,
            TaskRepository taskRepository,
            @Qualifier("virtualThreadExecutor")
            ExecutorService virtualThreadExecutor) {

        this.agentRepository = agentRepository;
        this.taskRepository = taskRepository;
        this.virtualThreadExecutor = virtualThreadExecutor;
    }

    // Submit a new task
    public AgentTask submitTask(
            String agentId,
            String taskDescription) {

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

        // Store task before execution
        taskRepository.save(task);

        // Execute task in background
        virtualThreadExecutor.submit(() -> executeTask(task, agent));

        return task;
    }

    // Execute task in a virtual thread


    private void executeTask(AgentTask task, Agent agent) {

        long startTime = System.currentTimeMillis();

        try {

            // Update task status atomically
            task.markRunning();

            System.out.println("\n========== TASK STARTED ==========");

            System.out.println("Task ID: " + task.getTaskId());

            System.out.println("Agent: " + agent.getAgentName());

            System.out.println("Start Time: "
                    + LocalDateTime.now());

            System.out.println("Thread: "
                    + Thread.currentThread());

            System.out.println("Is Virtual Thread: "
                    + Thread.currentThread().isVirtual());

            // Simulate task execution
            Thread.sleep(5000);

            String result = "Task completed successfully by "
                    + agent.getAgentName()
                    + ". Task: " + task.getTaskDescription();

            // Update completion information atomically
            task.markCompleted(
                    result,
                    LocalDateTime.now()
            );

            long endTime = System.currentTimeMillis();

            System.out.println("Completion Time: "
                    + LocalDateTime.now());

            System.out.println("Execution Duration: "
                    + (endTime - startTime) + " ms");

            System.out.println("========== TASK COMPLETED ==========\n");

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            task.markFailed(
                    "Task execution was interrupted",
                    LocalDateTime.now()
            );

        } catch (Exception exception) {

            task.markFailed(
                    exception.getMessage(),
                    LocalDateTime.now()
            );
        }
    }



    // Retrieve task status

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
