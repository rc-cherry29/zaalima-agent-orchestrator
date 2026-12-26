
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class TaskCancellationTest {

    private AgentRepository agentRepository;
    private TaskRepository taskRepository;
    private ExecutorService virtualThreadExecutor;
    private TaskExecutionService taskExecutionService;
    private Semaphore taskSemaphore;
    private DistributedLockService distributedLockService;
    private LoadBalancerService loadBalancerService;

    private static final int MAX_CONCURRENT_TASKS = 10;

    // Simulated Redis task storage for unit testing.
    private Map<String, AgentTask> storedTasks;

    @BeforeEach
    void setUp() {

        // Create repository mocks.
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

        // Simulate checking whether a task exists.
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

            // Reject missing tasks or unexpected current states.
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

        // Simulate atomic Redis cancellation.
        when(taskRepository.cancelTask(anyString()))
                .thenAnswer(invocation -> {

                    String taskId = invocation.getArgument(0);

                    AgentTask storedTask = storedTasks.get(taskId);

                    if (storedTask == null) {
                        return null;
                    }

                    TaskStatus previousStatus = storedTask.getStatus();

                    // Only QUEUED and RUNNING tasks can be cancelled.
                    if (previousStatus != TaskStatus.QUEUED
                            && previousStatus != TaskStatus.RUNNING) {
                        return null;
                    }

                    storedTask.setStatus(TaskStatus.CANCELLED);
                    storedTask.setResult(null);
                    storedTask.setErrorMessage("Task was cancelled");
                    storedTask.setCompletedAt(LocalDateTime.now());

                    return previousStatus;
                });

        // Create virtual-thread executor.
        virtualThreadExecutor =
                Executors.newVirtualThreadPerTaskExecutor();

        // Configure maximum local concurrent tasks.
        taskSemaphore = new Semaphore(MAX_CONCURRENT_TASKS);

        distributedLockService = mock(DistributedLockService.class);
        loadBalancerService = mock(LoadBalancerService.class);

        // Simulate successful Redis distributed lock acquisition.
        when(distributedLockService.acquireLock(
                anyString(),
                anyString(),
                any(Duration.class)
        )).thenReturn(true);

        // Simulate successful Redis distributed lock release.
        when(distributedLockService.releaseLock(
                anyString(),
                anyString()
        )).thenReturn(true);

        // Create a test agent.
        Agent agent = new Agent(
                "AGENT101",
                "ResearchAgent",
                AgentStatus.ACTIVE,
                "http://localhost:9001"
        );

        when(agentRepository.findById("AGENT101"))
                .thenReturn(agent);

        // Simulate successful Redis task-slot reservation.
        when(agentRepository.reserveTaskSlot(
                anyString(),
                anyInt()
        )).thenReturn(true);

        // Simulate successful Redis task-slot release.
        when(agentRepository.releaseTaskSlot(anyString()))
                .thenReturn(true);

        // Initialize TaskExecutionService.
        taskExecutionService = new TaskExecutionService(
                agentRepository,
                taskRepository,
                virtualThreadExecutor,
                taskSemaphore,
                distributedLockService,
                loadBalancerService
        );
    }

    @AfterEach
    void tearDown() {
        virtualThreadExecutor.close();
    }

    @Test
    void shouldCancelRunningTask() throws InterruptedException {

        AgentTask task = taskExecutionService.submitTask(
                "AGENT101",
                "Test cancellation",
                30
        );

        assertNotNull(task);

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(3);

        // Wait until the task reaches RUNNING.
        while (task.getStatus() == TaskStatus.QUEUED
                && System.nanoTime() < deadline) {

            Thread.sleep(10);
        }

        assertEquals(TaskStatus.RUNNING, task.getStatus());

        boolean cancelled =
                taskExecutionService.cancelTask(task.getTaskId());

        assertTrue(cancelled);

        assertEquals(TaskStatus.CANCELLED, task.getStatus());
        assertEquals("Task was cancelled", task.getErrorMessage());
        assertNull(task.getResult());
    }

    @Test
    void shouldNotCancelCompletedTask() {

        AgentTask task = new AgentTask(
                "TASK001",
                "AGENT101",
                "Completed task",
                TaskStatus.COMPLETED,
                LocalDateTime.now()
        );

        taskRepository.save(task);

        boolean cancelled =
                taskExecutionService.cancelTask("TASK001");

        assertFalse(cancelled);

        assertEquals(TaskStatus.COMPLETED, task.getStatus());
    }

    @Test
    void shouldAcceptMaximumTenConcurrentTasks() {

        List<AgentTask> tasks = new ArrayList<>();

        for (int i = 0; i < MAX_CONCURRENT_TASKS; i++) {

            AgentTask task = taskExecutionService.submitTask(
                    "AGENT101",
                    "Concurrency test " + i,
                    30
            );

            tasks.add(task);
        }

        assertEquals(MAX_CONCURRENT_TASKS, tasks.size());

        assertEquals(
                0,
                taskSemaphore.availablePermits(),
                "All ten permits should be occupied"
        );

        // Cancel all submitted tasks.
        for (AgentTask task : tasks) {

            assertTrue(
                    taskExecutionService.cancelTask(task.getTaskId())
            );
        }

        assertEquals(
                MAX_CONCURRENT_TASKS,
                taskSemaphore.availablePermits(),
                "All permits should be released after cancellation"
        );
    }

    @Test
    void shouldRejectEleventhTaskWhenLimitIsReached() {

        List<AgentTask> tasks = new ArrayList<>();

        try {

            for (int i = 0; i < MAX_CONCURRENT_TASKS; i++) {

                tasks.add(taskExecutionService.submitTask(
                        "AGENT101",
                        "Capacity test " + i,
                        30
                ));
            }

            ResponseStatusException exception = assertThrows(
                    ResponseStatusException.class,
                    () -> taskExecutionService.submitTask(
                            "AGENT101",
                            "Eleventh task",
                            30
                    )
            );

            assertEquals(
                    429,
                    exception.getStatusCode().value()
            );

        } finally {

            // Clean up submitted tasks.
            for (AgentTask task : tasks) {
                taskExecutionService.cancelTask(task.getTaskId());
            }
        }
    }

    @Test
    void shouldAcceptNewTaskAfterCancellationReleasesPermit() {

        List<AgentTask> tasks = new ArrayList<>();

        try {

            for (int i = 0; i < MAX_CONCURRENT_TASKS; i++) {

                tasks.add(taskExecutionService.submitTask(
                        "AGENT101",
                        "Capacity test " + i,
                        30
                ));
            }

            // Cancel one task to release its permit.
            assertTrue(
                    taskExecutionService.cancelTask(
                            tasks.get(0).getTaskId()
                    )
            );

            // Submit another task using the released permit.
            AgentTask newTask = taskExecutionService.submitTask(
                    "AGENT101",
                    "New task after cancellation",
                    30
            );

            assertNotNull(newTask);

            assertTrue(
                    newTask.getStatus() == TaskStatus.QUEUED
                            || newTask.getStatus() == TaskStatus.RUNNING
            );

            tasks.add(newTask);

        } finally {

            // Cancel remaining active tasks.
            for (AgentTask task : tasks) {

                if (task.getStatus() == TaskStatus.QUEUED
                        || task.getStatus() == TaskStatus.RUNNING) {

                    taskExecutionService.cancelTask(task.getTaskId());
                }
            }
        }
    }
}
