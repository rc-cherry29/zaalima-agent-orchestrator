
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

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class StructuredConcurrencyTest {

    private AgentRepository agentRepository;
    private TaskRepository taskRepository;

    private ExecutorService virtualThreadExecutor;
    private Semaphore taskSemaphore;

    private DistributedLockService distributedLockService;
    private LoadBalancerService loadBalancerService;

    // Simulated Redis task storage for unit testing.
    private Map<String, AgentTask> storedTasks;

    private static final int MAX_CONCURRENT_TASKS = 10;

    @BeforeEach
    void setUp() {

        // Mock the repositories.
        agentRepository = mock(AgentRepository.class);
        taskRepository = mock(TaskRepository.class);

        // Initialize test-only task storage.
        storedTasks = new ConcurrentHashMap<>();

        // Simulate saving tasks.
        when(taskRepository.save(any(AgentTask.class)))
                .thenAnswer(invocation -> {

                    AgentTask task = invocation.getArgument(0);

                    storedTasks.put(task.getTaskId(), task);

                    return task;
                });

        // Simulate retrieving tasks.
        when(taskRepository.findById(anyString()))
                .thenAnswer(invocation ->
                        storedTasks.get(invocation.getArgument(0)));

        // Simulate checking task existence.
        when(taskRepository.existsById(anyString()))
                .thenAnswer(invocation ->
                        storedTasks.containsKey(invocation.getArgument(0)));

        // Simulate atomic Redis task-status transitions.
        when(taskRepository.transitionStatus(
                anyString(),
                any(TaskStatus.class),
                any(TaskStatus.class),
                nullable(String.class),
                nullable(String.class),
                nullable(LocalDateTime.class)
        )).thenAnswer(invocation -> {

            String taskId = invocation.getArgument(0);
            TaskStatus expectedStatus = invocation.getArgument(1);
            TaskStatus newStatus = invocation.getArgument(2);
            String result = invocation.getArgument(3);
            String errorMessage = invocation.getArgument(4);
            LocalDateTime completedAt = invocation.getArgument(5);

            AgentTask storedTask = storedTasks.get(taskId);

            // Ensure the current state matches the expected state.
            if (storedTask == null
                    || storedTask.getStatus() != expectedStatus) {
                return false;
            }

            // Update the simulated Redis task record.
            storedTask.setStatus(newStatus);

            if (newStatus == TaskStatus.RUNNING) {
                storedTask.setResult(null);
                storedTask.setErrorMessage(null);
                storedTask.setCompletedAt(null);
            }

            if (newStatus == TaskStatus.COMPLETED) {
                storedTask.setResult(result);
                storedTask.setErrorMessage(null);
                storedTask.setCompletedAt(completedAt);
            }

            if (newStatus == TaskStatus.FAILED) {
                storedTask.setResult(null);
                storedTask.setErrorMessage(errorMessage);
                storedTask.setCompletedAt(completedAt);
            }

            return true;
        });

        // Create virtual-thread executor.
        virtualThreadExecutor =
                Executors.newVirtualThreadPerTaskExecutor();

        taskSemaphore = new Semaphore(MAX_CONCURRENT_TASKS);

        distributedLockService = mock(DistributedLockService.class);
        loadBalancerService = mock(LoadBalancerService.class);

        // Simulate successful distributed lock acquisition.
        when(distributedLockService.acquireLock(
                anyString(),
                anyString(),
                any(Duration.class)
        )).thenReturn(true);

        // Simulate successful distributed lock release.
        when(distributedLockService.releaseLock(
                anyString(),
                anyString()
        )).thenReturn(true);

        // Simulate successful Redis agent-slot reservation.
        when(agentRepository.reserveTaskSlot(
                anyString(),
                anyInt()
        )).thenReturn(true);

        // Simulate successful Redis agent-slot release.
        when(agentRepository.releaseTaskSlot(anyString()))
                .thenReturn(true);

        // Create a test agent.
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
    void shouldExecuteAllThreeSubtasksSuccessfully()
            throws InterruptedException {

        TaskExecutionService service =
                new TaskExecutionService(
                        agentRepository,
                        taskRepository,
                        virtualThreadExecutor,
                        taskSemaphore,
                        distributedLockService,
                        loadBalancerService
                );

        AgentTask task = service.submitTask(
                "AGENT101",
                "Structured concurrency test",
                3
        );

        waitForTerminalStatus(task);

        assertEquals(TaskStatus.COMPLETED, task.getStatus());

        assertNotNull(task.getResult());

        assertTrue(task.getResult().contains("Collected input data"));
        assertTrue(task.getResult().contains("Processed data"));
        assertTrue(task.getResult().contains("Generated result"));
    }

    @Test
    void shouldPropagateChildFailureAndCancelOtherSubtasks()
            throws InterruptedException {

        CountDownLatch allChildrenStarted =
                new CountDownLatch(3);

        AtomicInteger interruptedChildren =
                new AtomicInteger(0);

        TaskExecutionService service =
                new TaskExecutionService(
                        agentRepository,
                        taskRepository,
                        virtualThreadExecutor,
                        taskSemaphore,
                        distributedLockService,
                        loadBalancerService
                ) {

                    @Override
                    protected String executeSubtask(
                            String subtaskName,
                            long durationMillis,
                            String result)
                            throws InterruptedException {

                        allChildrenStarted.countDown();

                        if (!allChildrenStarted.await(
                                5, TimeUnit.SECONDS)) {

                            throw new IllegalStateException(
                                    "Child tasks did not start in time"
                            );
                        }

                        if ("DATA_PROCESSING".equals(subtaskName)) {

                            throw new IllegalStateException(
                                    "Simulated processing failure"
                            );
                        }

                        try {

                            Thread.sleep(10_000);

                        } catch (InterruptedException exception) {

                            interruptedChildren.incrementAndGet();

                            throw exception;
                        }

                        return result;
                    }
                };

        AgentTask task = service.submitTask(
                "AGENT101",
                "Failure propagation test",
                30
        );

        waitForTerminalStatus(task);

        assertEquals(TaskStatus.FAILED, task.getStatus());

        assertEquals(
                "Simulated processing failure",
                task.getErrorMessage()
        );

        assertTrue(
                interruptedChildren.get() >= 1,
                "At least one remaining child should be interrupted"
        );
    }

    @Test
    void shouldFailAndInterruptChildrenWhenExecutionDeadlineExpires()
            throws InterruptedException {

        CountDownLatch allChildrenStarted =
                new CountDownLatch(3);

        AtomicInteger interruptedChildren =
                new AtomicInteger(0);

        TaskExecutionService service =
                new TaskExecutionService(
                        agentRepository,
                        taskRepository,
                        virtualThreadExecutor,
                        taskSemaphore,
                        distributedLockService,
                        loadBalancerService
                ) {

                    @Override
                    protected String executeSubtask(
                            String subtaskName,
                            long durationMillis,
                            String result)
                            throws InterruptedException {

                        allChildrenStarted.countDown();

                        if (!allChildrenStarted.await(
                                5, TimeUnit.SECONDS)) {

                            throw new IllegalStateException(
                                    "Child tasks did not start in time"
                            );
                        }

                        try {

                            // Deliberately exceed the execution deadline.
                            Thread.sleep(10_000);

                        } catch (InterruptedException exception) {

                            interruptedChildren.incrementAndGet();

                            throw exception;
                        }

                        return result;
                    }
                };

        AgentTask task = service.submitTask(
                "AGENT101",
                "Timeout handling test",
                1
        );

        waitForTerminalStatus(task);

        assertEquals(
                TaskStatus.FAILED,
                task.getStatus()
        );

        assertEquals(
                "Task execution timed out after 1 seconds",
                task.getErrorMessage()
        );

        assertEquals(
                0,
                allChildrenStarted.getCount(),
                "All three child tasks should have started"
        );

        assertTrue(
                interruptedChildren.get() >= 1,
                "Unfinished child tasks should be interrupted"
        );
    }

    @Test
    void shouldExecuteTwoThousandSubtasksWithinOneScope()
            throws InterruptedException {

        final int expectedSubtasks = 2_000;

        AtomicInteger completedChildren =
                new AtomicInteger(0);

        TaskExecutionService service =
                new TaskExecutionService(
                        agentRepository,
                        taskRepository,
                        virtualThreadExecutor,
                        taskSemaphore,
                        distributedLockService,
                        loadBalancerService,
                        expectedSubtasks
                ) {

                    @Override
                    protected String executeSubtask(
                            String subtaskName,
                            long durationMillis,
                            String result) {

                        completedChildren.incrementAndGet();

                        return result;
                    }
                };

        long startTime = System.nanoTime();

        AgentTask task = service.submitTask(
                "AGENT101",
                "2000 parallel subtask scalability test",
                30
        );

        waitForTerminalStatus(task);

        long executionTimeMillis = TimeUnit.NANOSECONDS.toMillis(
                System.nanoTime() - startTime
        );

        assertEquals(
                TaskStatus.COMPLETED,
                task.getStatus(),
                "Parent task should complete successfully"
        );

        assertEquals(
                expectedSubtasks,
                completedChildren.get(),
                "All 2000 child tasks should complete"
        );

        assertNotNull(task.getResult());

        System.out.println("========== SCALABILITY TEST ==========");
        System.out.println("Expected subtasks: " + expectedSubtasks);
        System.out.println("Completed subtasks: " + completedChildren.get());
        System.out.println("Execution time: " + executionTimeMillis + " ms");

        System.out.println(
                "Parent thread is virtual: "
                        + Thread.currentThread().isVirtual()
        );

        System.out.println("======================================");
    }

    // Wait until the parent task reaches a terminal state.
    private void waitForTerminalStatus(AgentTask task)
            throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(10);

        while (task.getStatus() == TaskStatus.QUEUED
                || task.getStatus() == TaskStatus.RUNNING) {

            if (System.nanoTime() >= deadline) {
                fail("Task did not reach a terminal status in time");
            }

            Thread.sleep(20);
        }
    }
}
