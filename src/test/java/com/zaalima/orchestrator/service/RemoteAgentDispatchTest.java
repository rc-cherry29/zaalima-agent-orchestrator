
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RemoteAgentDispatchTest {

    private static final int MAX_CONCURRENT_TASKS = 5;

    private static final String AGENT_ID = "REMOTE-AGENT-001";
    private CountDownLatch executionFinished;
    private static final String TASK_DESCRIPTION =
            "Process remote research data";

    private AgentRepository agentRepository;
    private TaskRepository taskRepository;

    private ExecutorService virtualThreadExecutor;
    private Semaphore taskSemaphore;

    private DistributedLockService distributedLockService;
    private LoadBalancerService loadBalancerService;
    private RemoteAgentClient remoteAgentClient;

    private TaskExecutionService taskExecutionService;

    private Agent agent;

    @BeforeEach
    void setUp() {

        executionFinished = new CountDownLatch(1);

        agentRepository = mock(AgentRepository.class);
        taskRepository = mock(TaskRepository.class);

        distributedLockService =
                mock(DistributedLockService.class);

        loadBalancerService =
                mock(LoadBalancerService.class);

        remoteAgentClient =
                mock(RemoteAgentClient.class);

        virtualThreadExecutor =
                Executors.newVirtualThreadPerTaskExecutor();

        taskSemaphore =
                new Semaphore(MAX_CONCURRENT_TASKS);

        agent = new Agent(
                AGENT_ID,
                "ResearchAgent",
                AgentStatus.ACTIVE,
                "http://localhost:9001"
        );

        when(agentRepository.findById(AGENT_ID))
                .thenReturn(agent);

        when(agentRepository.reserveTaskSlot(
                anyString(),
                anyInt()
        )).thenReturn(true);

        when(agentRepository.releaseTaskSlot(anyString()))
                .thenAnswer(invocation -> {
                    executionFinished.countDown();
                    return true;
                });

        when(distributedLockService.acquireLock(
                anyString(),
                anyString(),
                any(Duration.class)
        )).thenReturn(true);

        when(distributedLockService.releaseLock(
                anyString(),
                anyString()
        )).thenReturn(true);

        when(taskRepository.transitionStatus(
                anyString(),
                any(TaskStatus.class),
                any(TaskStatus.class),
                nullable(String.class),
                nullable(String.class),
                nullable(LocalDateTime.class)
        )).thenReturn(true);

        // Use the production constructor with RemoteAgentClient.
        taskExecutionService = new TaskExecutionService(
                agentRepository,
                taskRepository,
                virtualThreadExecutor,
                taskSemaphore,
                distributedLockService,
                loadBalancerService,
                remoteAgentClient,
                3
        );
    }

    @AfterEach
    void tearDown() {

        virtualThreadExecutor.close();
    }

    @Test
    void shouldDispatchTaskToRemoteAgentAndCompleteSuccessfully()
            throws InterruptedException {

        // Generate a response containing the actual submitted task ID.
        when(remoteAgentClient.executeTask(
                eq(agent),
                anyString(),
                eq(TASK_DESCRIPTION),
                eq(2)
        )).thenAnswer(invocation -> {

            String taskId = invocation.getArgument(1);

            return new RemoteAgentClient.RemoteTaskResponse(
                    taskId,
                    "ResearchAgent",
                    "COMPLETED",
                    "Remote agent successfully processed research data",
                    LocalDateTime.now(),
                    LocalDateTime.now(),
                    150
            );
        });

        AgentTask task = taskExecutionService.submitTask(
                AGENT_ID,
                TASK_DESCRIPTION,
                2
        );

        // Wait until the background execution releases its permit.
        awaitExecutionFinished();

        assertEquals(TaskStatus.COMPLETED, task.getStatus());

        assertEquals(
                "Remote agent successfully processed research data",
                task.getResult()
        );

        assertNull(task.getErrorMessage());

        verify(remoteAgentClient, times(1)).executeTask(
                eq(agent),
                eq(task.getTaskId()),
                eq(TASK_DESCRIPTION),
                eq(2)
        );

        verify(taskRepository).transitionStatus(
                eq(task.getTaskId()),
                eq(TaskStatus.QUEUED),
                eq(TaskStatus.RUNNING),
                isNull(),
                isNull(),
                isNull()
        );

        verify(taskRepository).transitionStatus(
                eq(task.getTaskId()),
                eq(TaskStatus.RUNNING),
                eq(TaskStatus.COMPLETED),
                eq("Remote agent successfully processed research data"),
                isNull(),
                any(LocalDateTime.class)
        );

        verify(distributedLockService).releaseLock(
                eq(task.getTaskId()),
                anyString()
        );

        verify(agentRepository).releaseTaskSlot(AGENT_ID);

        assertEquals(
                MAX_CONCURRENT_TASKS,
                taskSemaphore.availablePermits()
        );
    }

    @Test
    void shouldMarkTaskFailedWhenRemoteAgentReturnsFailure()
            throws InterruptedException {

        // Simulate a remote agent that cannot complete the task.
        when(remoteAgentClient.executeTask(
                eq(agent),
                anyString(),
                eq(TASK_DESCRIPTION),
                eq(2)
        )).thenAnswer(invocation -> {

            String taskId = invocation.getArgument(1);

            return new RemoteAgentClient.RemoteTaskResponse(
                    taskId,
                    "ResearchAgent",
                    "FAILED",
                    null,
                    LocalDateTime.now(),
                    LocalDateTime.now(),
                    100
            );
        });

        AgentTask task = taskExecutionService.submitTask(
                AGENT_ID,
                TASK_DESCRIPTION,
                2
        );

        awaitExecutionFinished();

        assertEquals(TaskStatus.FAILED, task.getStatus());

        assertEquals(
                "Remote agent execution did not complete successfully. Status: FAILED",
                task.getErrorMessage()
        );

        assertNull(task.getResult());

        verify(remoteAgentClient, times(1)).executeTask(
                eq(agent),
                eq(task.getTaskId()),
                eq(TASK_DESCRIPTION),
                eq(2)
        );

        verify(taskRepository).transitionStatus(
                eq(task.getTaskId()),
                eq(TaskStatus.RUNNING),
                eq(TaskStatus.FAILED),
                isNull(),
                contains("Remote agent execution did not complete successfully"),
                any(LocalDateTime.class)
        );

        // Resources must be released even when remote execution fails.
        verify(distributedLockService).releaseLock(
                eq(task.getTaskId()),
                anyString()
        );

        verify(agentRepository).releaseTaskSlot(AGENT_ID);

        assertEquals(
                MAX_CONCURRENT_TASKS,
                taskSemaphore.availablePermits()
        );
    }

    // Wait for asynchronous execution and resource cleanup.
    private void awaitExecutionFinished()
            throws InterruptedException {

        assertTrue(
                executionFinished.await(10, TimeUnit.SECONDS),
                "Remote task execution did not finish within 10 seconds"
        );
    }
}
