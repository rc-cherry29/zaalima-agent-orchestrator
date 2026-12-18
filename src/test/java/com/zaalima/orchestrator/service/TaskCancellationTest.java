
package com.zaalima.orchestrator.service;

import com.zaalima.orchestrator.entity.Agent;
import com.zaalima.orchestrator.entity.AgentTask;
import com.zaalima.orchestrator.enums.AgentStatus;
import com.zaalima.orchestrator.enums.TaskStatus;
import com.zaalima.orchestrator.repository.AgentRepository;
import com.zaalima.orchestrator.repository.TaskRepository;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TaskCancellationTest {

    private AgentRepository agentRepository;
    private TaskRepository taskRepository;
    private ExecutorService virtualThreadExecutor;
    private TaskExecutionService taskExecutionService;
    private Semaphore taskSemaphore;
    private DistributedLockService distributedLockService;
    private static final int MAX_CONCURRENT_TASKS = 10;

    @BeforeEach
    void setUp() {

        agentRepository = mock(AgentRepository.class);
        taskRepository = new TaskRepository();

        virtualThreadExecutor =
                Executors.newVirtualThreadPerTaskExecutor();

        taskSemaphore = new Semaphore(MAX_CONCURRENT_TASKS);
        distributedLockService = mock(DistributedLockService.class);

        when(distributedLockService.acquireLock(
                anyString(),
                anyString(),
                any(Duration.class)
        )).thenReturn(true);
        taskExecutionService = new TaskExecutionService(
                agentRepository,
                taskRepository,
                virtualThreadExecutor,
                taskSemaphore,
                distributedLockService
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
                "Test cancellation",
                30
        );

        assertNotNull(task);

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(3);

        while (task.getStatus() == TaskStatus.QUEUED
                && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }

        assertEquals(
                TaskStatus.RUNNING,
                task.getStatus()
        );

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

            assertTrue(
                    taskExecutionService.cancelTask(
                            tasks.get(0).getTaskId()
                    )
            );

            AgentTask newTask = taskExecutionService.submitTask(
                    "AGENT101",
                    "New task after cancellation",
                    30
            );

            assertNotNull(newTask);

            // Execution is asynchronous: QUEUED or RUNNING is valid.
            assertTrue(

                    newTask.getStatus() == TaskStatus.QUEUED
                            || newTask.getStatus() == TaskStatus.RUNNING
            );

            // Include the new task in cleanup.
            tasks.add(newTask);

        } finally {

            for (AgentTask task : tasks) {
                if (task.getStatus() == TaskStatus.QUEUED
                        || task.getStatus() == TaskStatus.RUNNING) {
                    taskExecutionService.cancelTask(task.getTaskId());
                }
            }
        }
    }

}
