
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TaskCancellationTest {

    private AgentRepository agentRepository;
    private TaskRepository taskRepository;
    private ExecutorService virtualThreadExecutor;
    private TaskExecutionService taskExecutionService;

    @BeforeEach
    void setUp() {

        agentRepository = mock(AgentRepository.class);
        taskRepository = new TaskRepository();

        virtualThreadExecutor =
                Executors.newVirtualThreadPerTaskExecutor();

        taskExecutionService = new TaskExecutionService(
                agentRepository,
                taskRepository,
                virtualThreadExecutor
        );

        Agent agent = new Agent(
                "AGENT101",
                "ResearchAgent",
                AgentStatus.ACTIVE,
                "http://localhost:9001"
        );

        when(agentRepository.findById("AGENT101"))
                .thenReturn(agent);
    }

    @AfterEach
    void tearDown() {
        virtualThreadExecutor.close();
    }

    @Test
    void shouldCancelRunningTask() throws InterruptedException {

        AgentTask task = taskExecutionService.submitTask(
                "AGENT101",
                "Test cancellation"
        );

        assertNotNull(task);

        // Wait until task starts running
        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(2);

        while (task.getStatus() == TaskStatus.QUEUED
                && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }

        assertEquals(
                TaskStatus.RUNNING,
                task.getStatus(),
                "Task should be running before cancellation"
        );

        // Cancel the running task
        boolean cancelled =
                taskExecutionService.cancelTask(task.getTaskId());

        assertTrue(cancelled);

        assertEquals(
                TaskStatus.CANCELLED,
                task.getStatus()
        );

        assertEquals(
                "Task was cancelled",
                task.getErrorMessage()
        );

        assertNull(task.getResult());
    }

    @Test
    void shouldNotCancelCompletedTask() {

        AgentTask task = new AgentTask(
                "TASK001",
                "AGENT101",
                "Completed task",
                TaskStatus.COMPLETED,
                java.time.LocalDateTime.now()
        );

        taskRepository.save(task);

        boolean cancelled =
                taskExecutionService.cancelTask("TASK001");

        assertFalse(cancelled);

        assertEquals(
                TaskStatus.COMPLETED,
                task.getStatus()
        );
    }
}
