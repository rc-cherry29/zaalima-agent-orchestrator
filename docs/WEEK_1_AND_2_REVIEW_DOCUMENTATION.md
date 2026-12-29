# HIGH-CONCURRENCY AUTONOMOUS AGENT ORCHESTRATOR

## WEEK 1 & WEEK 2 PROJECT REVIEW DOCUMENTATION

**Organization:** Zaalima Development Pvt. Ltd.  
**Project:** High-Concurrency Autonomous Agent Orchestrator  
- **Review Period:** Week 1 and Week 2
- **Technology Stack:** Java 21, Spring Boot, Redis, REST, gRPC, Docker, Maven
**Repository:** https://github.com/rc-cherry29/zaalima-agent-orchestrator

**Document Purpose:** Explain the objectives, architecture, implementation, component responsibilities, operational workflow, demonstration commands, testing evidence and current limitations of the first two development weeks.

---

# 1. EXECUTIVE SUMMARY

The High-Concurrency Autonomous Agent Orchestrator is a backend application designed to register autonomous agents, accept tasks, select available agents and coordinate task execution across multiple orchestrator instances.

The project explores Java 21 concurrency features and distributed coordination using Redis.

During Week 1, the implementation established the Spring Boot application, Java 21 Virtual Thread execution support, REST APIs for agent registration and management, and a gRPC interface for agent registration.

During Week 2, the implementation introduced Structured Concurrency, Redis-backed shared agent and task storage, Redis Pub/Sub event publication, distributed locking, utilization-based load balancing and task-slot reservation.

The application follows a layered architecture consisting of controllers, services and repositories. REST and gRPC provide communication interfaces, while Redis provides shared state and coordination between orchestrator instances.

The project is currently a learning and demonstration implementation. The reported local HTTP benchmark covered 100 requests, and a Structured Concurrency test demonstrated 2,000 child tasks under one scope. The target of 10,000 concurrent connections has not yet been verified.

# 2. PROBLEM STATEMENT

A conventional thread-per-request approach can become resource-intensive when a backend must handle a large number of concurrent I/O-bound operations.

An autonomous agent orchestration system also needs to coordinate tasks across multiple application instances without depending exclusively on local in-memory data.

For example, consider a system containing multiple autonomous agents:

- Research Agent
- Data Processing Agent
- Monitoring Agent
- Reporting Agent

When a user submits a task, the orchestrator must identify an eligible agent, check its availability, coordinate task execution and maintain the task status.

If several clients submit tasks simultaneously, the system must prevent resource conflicts and avoid overloading individual agents.

The project addresses these requirements through:

1. Java 21 Virtual Threads for lightweight concurrent execution.
2. Structured Concurrency for coordinating related child tasks.
3. REST and gRPC interfaces for application communication.
4. Redis for shared agent and task information.
5. Redis Lua scripts for atomic state updates and task-slot reservation.
6. Distributed locking to coordinate access to shared resources.
7. Load balancing to select eligible and less-utilized agents.

# 3. PROJECT OBJECTIVES AND WEEK-WISE SCOPE

## 3.1 Week 1 – Backend and Concurrency Foundation

1. Establish the Spring Boot backend using Java 21.
2. Enable Java Virtual Threads for task execution and Spring request handling.
3. Create REST APIs for agent registration and management.
4. Define a gRPC service for agent registration.
5. Implement the controller-service-repository architecture.
6. Establish the GitHub repository and signed-commit workflow.

## 3.2 Week 2 – Distributed Coordination and Task Management

1. Introduce Structured Concurrency for grouped task execution.
2. Add Redis-backed shared agent and task state.
3. Publish agent-registration events using Redis Pub/Sub.
4. Implement Redis distributed lock acquisition and owner-checked release.
5. Implement agent selection using utilization metrics.
6. Add Redis-based task-slot reservation and release.
7. Implement foundational concurrency and integration tests.

# 4. TECHNOLOGY STACK

| Technology | Role in the project |
|---|---|
| Java 21 | Main programming language and concurrency runtime for the backend. |
| Spring Boot | Provides the application framework, dependency injection and backend configuration. |
| Spring Web MVC | Exposes REST endpoints for agent and task operations. |
| Spring gRPC | Provides Remote Procedure Call communication for agent registration. |
| Java Virtual Threads | Enables lightweight thread-per-task execution for concurrent I/O-bound workloads. |
| Structured Concurrency | Coordinates the lifecycle, completion and failure of related child tasks. |
| Redis | Stores shared agent and task information and provides distributed coordination. |
| Redis Pub/Sub | Broadcasts agent-registration events to subscribed application instances. |
| Redis Lua Scripts | Executes related Redis operations atomically. |
| Resilience4j | Provides circuit-breaker and bulkhead protection for Redis lock acquisition. |
| Maven | Manages project dependencies, compilation, testing and packaging. |
| Docker Compose | Starts multiple orchestrator instances and Redis in a local environment. |
| JUnit 5 | Provides automated unit and integration testing. |
| Jackson | Serializes Java objects into JSON and deserializes JSON into Java objects. |

## 4.1 Technology Version Note

The current `pom.xml` declares:

- Java: 21
- Spring Boot: 4.2.0
- Java preview features: Enabled

The original Week 1 brief referred to Spring Boot 3. The current implementation uses Spring Boot 4.2.0. This version difference should be discussed with the project mentor and documented as an implementation-version choice.

The current project must not be described as Spring Boot 3 unless its build configuration is changed accordingly.

# 5. HIGH-LEVEL SYSTEM ARCHITECTURE

The application consists of two orchestrator instances connected to one shared Redis service.

Each orchestrator instance exposes HTTP and gRPC communication interfaces. Both instances use Redis to access shared agent information, task information, locks and task-slot counters.

## 5.1 Architecture Diagram

```text
                     CLIENT APPLICATIONS
                             |
                    REST API / gRPC API
                             |
             +---------------+---------------+
             |                               |
             v                               v
     ORCHESTRATOR NODE 1             ORCHESTRATOR NODE 2
       HTTP :8080                      HTTP :8080
       gRPC :9090                      gRPC :9090
             |                               |
             +---------------+---------------+
                             |
                             v
                       SHARED REDIS
                         Redis 7
                             |
          +------------------+------------------+
          |                  |                  |
          v                  v                  v
      AGENT DATA          TASK DATA         LOCK DATA
      Agent records       Task records      Lock keys
      Agent index         Task index        Owner tokens
      Slot counters       Task status       TTL values
          |
          v
       REDIS PUB/SUB
       agent-events
          |
          +---------------------------+
          |                           |
          v                           v
     Subscriber 1                Subscriber 2
```

The diagram represents the local multi-instance environment. It does not imply that a production-grade high-availability deployment or a 10,000-connection benchmark has been completed.

## 5.2 Current Host Port Mapping

The current Docker Compose configuration uses the following host ports:

| Component | Host Port | Container Port |
|---|---:|---:|
| Orchestrator 1 HTTP | 18080 | 8080 |
| Orchestrator 1 gRPC | 19090 | 9090 |
| Orchestrator 2 HTTP | 8083 | 8080 |
| Orchestrator 2 gRPC | 9091 | 9090 |
| Redis | 6379 | 6379 |

Both orchestrator containers use the same internal application ports but are exposed through different host ports.

# 6. COMPONENT ROLES AND RESPONSIBILITIES

The application follows a layered architecture. Each layer has a separate responsibility.

## 6.1 Controller Layer

| Component | Responsibility |
|---|---|
| AgentController | Receives REST requests for agent registration, retrieval and listing. |
| TaskController | Receives task submission, automatic dispatch, status retrieval and cancellation requests. |
| BenchmarkController | Provides controlled HTTP benchmark endpoints. |
| AgentGrpcService | Implements the gRPC agent-registration operation. |

The controller layer is responsible for receiving requests, validating input and forwarding operations to the appropriate service.

## 6.2 Service Layer

| Component | Responsibility |
|---|---|
| AgentService | Registers agents and handles agent-related business operations. |
| TaskExecutionService | Coordinates task submission, execution, status changes and cancellation. |
| LoadBalancerService | Selects suitable agents according to utilization and available capacity. |
| DistributedLockService | Acquires and releases Redis distributed locks using owner tokens. |

The service layer contains the application's main business logic.

## 6.3 Repository Layer

| Component | Responsibility |
|---|---|
| AgentRepository | Stores, retrieves and indexes agent records in Redis. |
| TaskRepository | Stores task records and manages task-status transitions in Redis. |

The repository layer abstracts Redis storage operations from the service layer.

## 6.4 Configuration Layer

| Component | Responsibility |
|---|---|
| VirtualThreadConfig | Creates the virtual-thread-per-task executor. |
| TaskConcurrencyConfig | Creates the Semaphore used to limit concurrent tasks. |
| RedisConfig | Configures the Redis Pub/Sub topic and subscriber listener container. |
| SecurityConfig | Configures the HTTP security filter chain. |
| ApiTokenAuthenticationFilter | Validates API tokens for protected HTTP requests. |
| GrpcAuthenticationInterceptor | Validates authentication metadata on gRPC requests. |

## 6.5 Messaging Layer

| Component | Responsibility |
|---|---|
| AgentEventPublisher | Publishes agent-registration events to Redis. |
| AgentEventSubscriber | Receives and logs events from Redis Pub/Sub. |

The current subscriber receives and logs messages. Application-specific downstream event processing remains future work.

# 7. COMPLETE APPLICATION WORKFLOW

This section explains how the components work together when the system receives a request.

## 7.1 Agent Registration Workflow

```text
Client sends agent-registration request
                 |
                 v
          AgentController
                 |
                 v
            AgentService
                 |
                 v
          AgentRepository
                 |
                 v
               Redis
                 |
                 v
       Agent registration saved
                 |
                 v
        AgentEventPublisher
                 |
                 v
        Redis agent-events channel
                 |
                 v
        AgentEventSubscriber
                 |
                 v
          API response
```

Steps:

1. A client sends an agent-registration request through REST or gRPC.
2. The controller or gRPC service validates the request.
3. The request is forwarded to `AgentService`.
4. `AgentService` creates an Agent entity with ACTIVE status.
5. `AgentRepository` atomically registers the agent in Redis.
6. Duplicate agent IDs are rejected.
7. After successful registration, `AgentEventPublisher` publishes an event.
8. Redis delivers the message to active subscribers.
9. The registration response is returned to the client.

## 7.2 Automatic Task Submission Workflow

```text
Client submits a task
          |
          v
     TaskController
          |
          v
  TaskExecutionService
          |
          v
 Acquire local Semaphore permit
          |
          v
    LoadBalancerService
          |
          v
 Select eligible agent
          |
          v
 Reserve Redis agent task slot
          |
          v
      Generate Task ID
          |
          v
  Save task with QUEUED status
          |
          v
   Execute using executor
          |
          v
 Acquire Redis distributed lock
          |
          v
  Change status to RUNNING
          |
          v
    Coordinate execution
          |
          v
 Update status to COMPLETED / FAILED
          |
          v
 Release lock and task resources
          |
          v
 Return task status to client
```

The exact execution path depends on the application version. The current production `TaskExecutionService` uses remote Agent Runtime dispatch, added during Week 3. The original Week 1–2 local Structured Concurrency demonstration is retained in the test-oriented execution path.

# 8. WEEK 1 IMPLEMENTATION DETAILS

## 8.1 Spring Boot Application Setup

**Main source file:**

`src/main/java/com/zaalima/orchestrator/ZaalimaAgentOrchestratorApplication.java`

Purpose:

The Spring Boot entry point initializes the application context, discovers components and starts the embedded web server.

Main responsibilities:

- Initialize the Spring application.
- Configure dependency injection.
- Discover controllers, services and repositories.
- Start the application server.
- Initialize configured Redis and gRPC components.

## 8.2 Virtual Thread Implementation

**Source file:**

`src/main/java/com/zaalima/orchestrator/config/VirtualThreadConfig.java`

Implementation:

```java
@Configuration
public class VirtualThreadConfig {

    @Bean(name = "virtualThreadExecutor", destroyMethod = "close")
    public ExecutorService virtualThreadExecutor() {

        return Executors.newVirtualThreadPerTaskExecutor();
    }
}
```

Application configuration:

```properties
spring.threads.virtual.enabled=true
spring.main.keep-alive=true
```

Explanation:

`@Configuration` marks the class as a Spring configuration class.

`@Bean` registers the executor as a Spring-managed bean.

`Executors.newVirtualThreadPerTaskExecutor()` creates an executor that starts a new Virtual Thread for each submitted task.

`destroyMethod = "close"` ensures the executor is closed during application shutdown.

Functionality:

When multiple tasks are submitted, the executor allows them to run using lightweight Virtual Threads.

Virtual Threads are particularly useful for I/O-bound operations such as waiting for HTTP responses or Redis communication. They do not automatically improve CPU-bound processing speed.

## 8.3 Semaphore-Based Concurrency Control

**Source file:**

`src/main/java/com/zaalima/orchestrator/config/TaskConcurrencyConfig.java`

Implementation:

```java
@Configuration
public class TaskConcurrencyConfig {

    @Bean
    public Semaphore taskSemaphore(
            @Value("${task.max-concurrent:10}")
            int maxConcurrentTasks) {

        if (maxConcurrentTasks <= 0) {
            throw new IllegalArgumentException(
                "Maximum concurrent tasks must be greater than zero"
            );
        }

        return new Semaphore(maxConcurrentTasks);
    }
}
```

Configuration:

```properties
task.max-concurrent=10
```

Explanation:

A Semaphore controls the number of tasks that can enter a particular execution workflow.

The application initially has ten available permits.

When a task starts, it acquires one permit using `tryAcquire()`.

When the task finishes, the permit is returned using `release()`.

If no permit is available, the application rejects the new task rather than allowing the configured limit to be exceeded.

Virtual Threads and Semaphore solve different problems:

- Virtual Threads reduce the cost of managing concurrent execution.
- Semaphore limits the number of tasks allowed into the protected workflow.

## 8.4 REST API Implementation

**Source files:**

- `controller/AgentController.java`
- `dto/AgentDTO.java`
- `service/AgentService.java`
- `repository/AgentRepository.java`

Agent registration request:

```json
{
  "agentId": "AGENT-001",
  "agentName": "ResearchAgent",
  "endpoint": "http://localhost:9001"
}
```

Main endpoint:

```http
POST /api/agents
```

Additional endpoints:

```http
GET /api/agents
GET /api/agents/{agentId}
```

Explanation:

`AgentController` receives the REST request and validates the request DTO.

`AgentService` creates the Agent entity, checks for duplicate registration and applies business rules.

`AgentRepository` stores the agent record in Redis.

The controller returns the registered agent to the client.

The REST API also supports retrieving an individual agent and listing registered agents.

## 8.5 gRPC Implementation

**Source file:**

`src/main/proto/agent_service.proto`

The Protocol Buffers definition specifies:

- AgentService
- RegisterAgent RPC
- AgentRegistrationRequest
- AgentRegistrationResponse

Example service definition:

```protobuf
syntax = "proto3";

package agent;

service AgentService {

    rpc RegisterAgent (
        AgentRegistrationRequest
    ) returns (
        AgentRegistrationResponse
    );
}

message AgentRegistrationRequest {

    string agent_id = 1;
    string agent_name = 2;
    string endpoint = 3;
}

message AgentRegistrationResponse {

    string agent_id = 1;
    string message = 2;
    bool success = 3;
}
```

Implementation file:

`grpc/AgentGrpcService.java`

Explanation:

The Protocol Buffers definition acts as the communication contract.

The build generates Java classes and gRPC stubs.

`AgentGrpcService` implements the generated service and delegates registration to the existing `AgentService`.

This approach avoids duplicating business logic between REST and gRPC.

## 8.6 Authentication Implementation

REST authentication:

- `SecurityConfig.java`
- `ApiTokenAuthenticationFilter.java`

gRPC authentication:

- `GrpcAuthenticationInterceptor.java`

The client sends a Bearer token in the Authorization header or gRPC metadata.

The authentication component validates the token against the configured application token.

Requests without valid credentials are rejected.

This provides a basic token-based authentication mechanism for protected application endpoints.

# 9. WEEK 2 IMPLEMENTATION DETAILS

## 9.1 Redis Shared-State Implementation

Redis is used to store agent and task information so that multiple orchestrator instances can access the same data.

### AgentRepository

Source file:

`repository/AgentRepository.java`

Redis key structure:

```text
zaalima:agents:<AGENT_ID>
zaalima:agents:index
zaalima:agent-slots:<AGENT_ID>
```

Responsibilities:

1. Store agent records in JSON format.
2. Maintain a Redis Set containing registered agent IDs.
3. Retrieve individual agents.
4. Retrieve all registered agents.
5. Initialize and maintain task-slot counters.
6. Reserve and release agent task slots atomically.

### TaskRepository

Source file:

`repository/TaskRepository.java`

Redis key structure:

```text
zaalima:tasks:<TASK_ID>
zaalima:tasks:index
```

Responsibilities:

1. Store task records.
2. Maintain a task index.
3. Retrieve task information.
4. Update task status.
5. Perform guarded status transitions.
6. Cancel eligible tasks.

### Why Redis Lua Scripts Are Used

Redis executes Lua scripts atomically.

For example, agent registration must prevent two application instances from registering the same agent ID simultaneously.

The registration script:

```lua
if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end

redis.call('SET', KEYS[1], ARGV[1])
redis.call('SET', KEYS[3], 0)
redis.call('SADD', KEYS[2], ARGV[2])

return 1
```

This script:

1. Checks whether the agent already exists.
2. Stores the agent JSON.
3. Initializes the task-slot counter.
4. Adds the agent ID to the index.

Because the operation executes atomically in Redis, another instance cannot interleave its commands into the middle of this script.

## 9.2 Redis Pub/Sub Implementation

Source files:

- `messaging/AgentEventPublisher.java`
- `messaging/AgentEventSubscriber.java`
- `config/RedisConfig.java`

Channel:

```text
agent-events
```

Publisher workflow:

1. Successful agent registration triggers an event.
2. The event contains event type, agent ID, agent name, endpoint and timestamp.
3. Jackson converts the event object into JSON.
4. Redis publishes the JSON message to `agent-events`.

Subscriber workflow:

1. The subscriber listens to the Redis channel.
2. Redis delivers published messages to active subscribers.
3. The subscriber reads the message body.
4. The current implementation logs the event payload.

Important limitation:

The current subscriber demonstrates event reception and logging. Application-specific downstream event processing has not been implemented.

Redis Pub/Sub is not a durable message queue. Subscribers can miss messages while disconnected.

## 9.3 Structured Concurrency Implementation

Source file:

`service/TaskExecutionService.java`

Configuration:

```properties
task.structured.subtask-count=3
```

Purpose:

Structured Concurrency treats related child tasks as a group under one parent task.

Example parent task:

```text
Parent Task
    |
    +---- Data Collection
    |
    +---- Data Processing
    |
    +---- Result Generation
```

The project uses:

```java
try (var scope =
        new StructuredTaskScope.ShutdownOnFailure()) {

    var childTask1 = scope.fork(() -> performTask1());

    var childTask2 = scope.fork(() -> performTask2());

    var childTask3 = scope.fork(() -> performTask3());

    scope.joinUntil(deadline);

    scope.throwIfFailed();

    String result1 = childTask1.get();
    String result2 = childTask2.get();
    String result3 = childTask3.get();
}
```

Explanation:

`StructuredTaskScope.ShutdownOnFailure()` creates a scope that coordinates child tasks and shuts down sibling tasks after a failure.

`fork()` starts a child task within the scope.

`joinUntil()` waits for child completion until the defined deadline.

`throwIfFailed()` propagates a child-task failure to the parent.

`get()` retrieves the result of a completed child task.

The configured local demonstration divides work into:

1. DATA_COLLECTION
2. DATA_PROCESSING
3. RESULT_GENERATION

The child tasks use a simulated workload. They demonstrate execution coordination rather than performing actual research or data analysis.

The project's historical Structured Concurrency test demonstrated 2,000 child tasks under one scope. This is not a claim that 2,000 independent HTTP clients were handled simultaneously.

Java preview features must be enabled during compilation and execution.

## 9.4 Redis Distributed Locking

Source file:

`service/DistributedLockService.java`

Purpose:

A distributed lock prevents multiple application instances from simultaneously acquiring the same protected resource lock.

Redis key prefix:

```text
zaalima:lock:
```

Lock acquisition:

```java
Boolean acquired = redisTemplate.opsForValue()
    .setIfAbsent(
        lockKey,
        ownerToken,
        lockDuration
    );
```

Explanation:

- `setIfAbsent()` creates the lock only if the key does not already exist.
- `ownerToken` uniquely identifies the lock owner.
- `lockDuration` defines the lock expiration time.

Lock release uses a Lua script:

```lua
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
else
    return 0
end
```

Explanation:

1. Redis checks the stored owner token.
2. If the supplied token matches, Redis deletes the lock.
3. If the token does not match, the release operation is rejected.

This prevents one instance from deleting another instance's lock.

The TTL provides automatic expiration if an owner stops running.

Resilience4j integration:

- Circuit Breaker protects Redis lock acquisition from repeated failures.
- Bulkhead limits concurrent lock-acquisition calls.

Limitations:

Lock renewal and fencing-token mechanisms have not been implemented as part of this review scope.

## 9.5 Load Balancing Implementation

Source files:

- `service/LoadBalancerService.java`
- `entity/NodeMetrics.java`

Purpose:

The load balancer selects an eligible agent based on its utilization and available capacity.

The current utilization model considers:

- CPU utilization.
- Memory utilization.
- Active task count.

The task-load percentage is:

```text
Task Load (%) =
(Active Tasks / Maximum Concurrent Tasks) × 100
```

The weighted utilization score is:

```text
Utilization Score =
0.5 × CPU Utilization
+
0.3 × Memory Utilization
+
0.2 × Task Load
```

The agent with the lowest eligible score is preferred.

Example:

| Metric | Agent 1 | Agent 2 |
|---|---:|---:|
| CPU utilization | 80% | 30% |
| Memory utilization | 70% | 40% |
| Task load | 80% | 20% |

Agent 1 score:

```text
(0.5 × 80) + (0.3 × 70) + (0.2 × 80) = 77
```

Agent 2 score:

```text
(0.5 × 30) + (0.3 × 40) + (0.2 × 20) = 31
```

Agent 2 is preferred because it has the lower utilization score.

The load balancer:

1. Retrieves registered agents.
2. Filters offline agents.
3. Filters agents that have reached capacity.
4. Calculates utilization scores.
5. Sorts eligible agents by utilization.
6. Attempts to reserve a task slot in Redis.
7. Returns the selected agent after successful reservation.

The current implementation is a foundational utilization-based load balancer, not a complete production scheduler with adaptive health checks, queue fairness or automatic recovery.

# 10. TASK EXECUTION AND STATUS MANAGEMENT

## 10.1 Task Submission

The TaskController provides these endpoints:

```http
POST /api/agents/{agentId}/tasks
POST /api/agents/tasks/auto
GET /api/agents/tasks/{taskId}
DELETE /api/agents/tasks/{taskId}
```

The first endpoint submits a task to a specified agent.

The second endpoint requests automatic agent selection.

The third retrieves task status.

The fourth requests cancellation.

## 10.2 Task Status Lifecycle

The task lifecycle includes:

```text
QUEUED
   |
   v
RUNNING
   |
   +--------------------+
   |                    |
   v                    v
COMPLETED              FAILED
```

A task may also transition to `CANCELLED` if a valid cancellation is accepted.

## 10.3 Task Resource Management

The task execution workflow manages:

- Local Semaphore permits.
- Redis agent task-slot reservations.
- Redis distributed locks.
- Task status changes.
- Execution Futures.

The application attempts to release acquired resources when task execution completes or fails.

The current remote execution path was added during Week 3. For the Week 1–2 review, Structured Concurrency should be explained using its local demonstration and tests. Remote Agent Runtime dispatch should be presented as later development.

# 11. CONFIGURATION AND LOCAL EXECUTION

## 11.1 Important Configuration Values

| Property | Value | Meaning |
|---|---|---|
| `java.version` | 21 | Java runtime baseline |
| Spring Boot | 4.2.0 | Current framework version |
| `task.max-concurrent` | 10 | Local Semaphore concurrency limit |
| `task.structured.subtask-count` | 3 | Configured child-task count |
| `spring.threads.virtual.enabled` | true | Enables Spring Virtual Thread support |
| `spring.grpc.server.port` | 9090 | Default internal gRPC port |
| `spring.data.redis.host` | `${REDIS_HOST:localhost}` | Redis host |
| `spring.data.redis.port` | 6379 | Redis port |
| `app.security.api-token` | `${APP_API_TOKEN}` | Application API token |

The Tomcat configuration includes:

```properties
server.tomcat.max-connections=12000
server.tomcat.accept-count=1000
```

These are server configuration values. They are not proof that the application has successfully processed 12,000 simultaneous requests.

## 11.2 Docker Compose Services

The local environment consists of:

- Orchestrator 1
- Orchestrator 2
- Redis 7

Redis is configured with a named persistent volume.

The orchestrator instances share the Redis service using the Docker Compose service hostname `redis`.

# 12. IMPLEMENTATION AND DEMONSTRATION COMMANDS

This section contains the commands used to demonstrate the Week 1 and Week 2 implementation during the review.

All commands below use Windows PowerShell.

## 12.1 Navigate to the Project

```powershell
cd "C:\Users\ramch\Desktop\Spring Boot\demo\zaalima-agent-orchestrator"
```

Verify the current branch and repository status:

```powershell
git status --short --branch
git branch --show-current
```

## 12.2 Start Docker Services

```powershell
docker compose up -d
```

Check the running containers:

```powershell
docker compose ps
```

Check Redis connectivity:

```powershell
docker compose exec redis redis-cli ping
```

Expected result:

```text
PONG
```

## 12.3 Verify the Application Ports

```powershell
Test-NetConnection localhost -Port 18080

Test-NetConnection localhost -Port 8083

Test-NetConnection localhost -Port 6379
```

For gRPC:

```powershell
Test-NetConnection localhost -Port 19090

Test-NetConnection localhost -Port 9091
```

## 12.4 Create REST Authentication Headers

The `APP_API_TOKEN` environment variable must contain the same token used by the running containers.

Do not expose the token in a screenshot, report or public repository.

```powershell
$base = "http://localhost:18080"

$headers = @{
    Authorization = "Bearer $env:APP_API_TOKEN"
}
```

## 12.5 Demonstrate Agent Registration

Generate a unique review agent ID:

```powershell
$agentId = "REVIEW-AGENT-" + (Get-Date -Format "yyyyMMddHHmmss")
```

Prepare the registration request:

```powershell
$body = @{
    agentId = $agentId
    agentName = "ReviewResearchAgent"
    endpoint = "http://host.docker.internal:9001"
} | ConvertTo-Json
```

Send the registration request:

```powershell
$registeredAgent = Invoke-RestMethod `
    -Method Post `
    -Uri "$base/api/agents" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $body
```

Display the response:

```powershell
$registeredAgent | ConvertTo-Json -Depth 5
```

Expected behaviour:

The application validates the request, creates the Agent entity, stores it in Redis and returns the registered agent.

## 12.6 Retrieve Agent Details

```powershell
Invoke-RestMethod `
    -Method Get `
    -Uri "$base/api/agents/$agentId" `
    -Headers $headers |
    ConvertTo-Json -Depth 5
```

## 12.7 Retrieve All Registered Agents

```powershell
Invoke-RestMethod `
    -Method Get `
    -Uri "$base/api/agents" `
    -Headers $headers |
    ConvertTo-Json -Depth 5
```

## 12.8 Verify Agent Data in Redis

Retrieve the agent JSON:

```powershell
docker compose exec redis redis-cli GET "zaalima:agents:$agentId"
```

Retrieve the registered agent index:

```powershell
docker compose exec redis redis-cli SMEMBERS zaalima:agents:index
```

Retrieve the task-slot counter:

```powershell
docker compose exec redis redis-cli GET "zaalima:agent-slots:$agentId"
```

Expected initial task-slot count:

```text
0
```

## 12.9 Demonstrate Shared State Across Orchestrators

Retrieve the same agent through Orchestrator 2:

```powershell
$base2 = "http://localhost:8083"

Invoke-RestMethod `
    -Method Get `
    -Uri "$base2/api/agents/$agentId" `
    -Headers $headers |
    ConvertTo-Json -Depth 5
```

Expected behaviour:

The second orchestrator can retrieve an agent registered through the first because both use the same Redis service.

This demonstrates shared-state access across the two application instances.

## 12.10 Demonstrate Redis Pub/Sub

Inspect recent application logs:

```powershell
docker compose logs --since 5m orchestrator-1 orchestrator-2 |
    Select-String "Published Redis event|Received Redis event"
```

Expected log pattern:

```text
Published Redis event:
{"eventType":"AGENT_REGISTERED",...}

Received Redis event:
{"eventType":"AGENT_REGISTERED",...}
```

The exact number of received messages depends on the number of active subscribers.

## 12.11 Demonstrate Virtual Threads

Compile the project:

```powershell
.\mvnw.cmd compile
```

Run the Virtual Thread demonstration:

```powershell
java -cp target\classes com.zaalima.orchestrator.executor.VirtualThreadDemo
```

Expected output should contain:

```text
Is Virtual: true
```

This demonstrates that the submitted operations execute on Virtual Threads.

## 12.12 Run gRPC Integration Tests

```powershell
.\mvnw.cmd "-Dtest=AgentGrpcServiceIntegrationTest" test
```

The test class checks:

- Successful gRPC registration.
- Duplicate registration handling.
- Missing-field validation.
- Missing authentication rejection.
- Invalid authentication-token rejection.

## 12.13 Run Distributed Lock Tests

```powershell
.\mvnw.cmd "-Dtest=DistributedLockServiceTest" test
```

The tests cover:

- Successful lock acquisition.
- Rejection of competing acquisition.
- Incorrect owner-token release rejection.
- Correct owner-token release.
- Expiration behaviour.
- Resilience controls.

## 12.14 Run Load Balancer Tests

```powershell
.\mvnw.cmd "-Dtest=LoadBalancerServiceTest" test
```

The tests demonstrate:

- Selection of the least-utilized eligible agent.
- Ignoring offline agents.
- Ignoring agents at maximum task capacity.
- Handling the absence of available agents.
- Utilization-score calculation.

## 12.15 Run Structured Concurrency Tests

```powershell
.\mvnw.cmd "-Dtest=StructuredConcurrencyTest" test
```

The tests cover:

- Successful child-task execution.
- Failure propagation.
- Interruption handling.
- Timeout handling.
- Large child-task fan-out.

A historical test completed 2,000 child tasks inside one Structured Concurrency scope.

## 12.16 Run Task Cancellation Tests

```powershell
.\mvnw.cmd "-Dtest=TaskCancellationTest" test
```

The tests cover:

- Cancelling a running task.
- Avoiding cancellation of an already completed task.
- Enforcing the configured local concurrency limit.
- Releasing permits after cancellation.

## 12.17 Run the Full Test Suite

```powershell
.\mvnw.cmd clean test
```

To create the packaged application:

```powershell
.\mvnw.cmd clean package
```

The full test suite requires the necessary application configuration and the Redis service used by integration tests.

## 12.18 Inspect Application Logs

```powershell
docker compose logs --tail 150 orchestrator-1

docker compose logs --tail 150 orchestrator-2

docker compose logs --tail 100 redis
```

## 12.19 Stop the Environment

```powershell
docker compose down
```

The command stops and removes the containers and network. The named Redis volume is retained unless explicitly removed.

Do not use `docker compose down -v` during the review unless you intentionally want to delete the Redis persistent volume.

# 13. TESTING AND VERIFICATION

The project contains automated tests for:

- Spring application startup.
- Agent service operations.
- Redis distributed locking.
- Load balancing.
- Structured Concurrency.
- Task cancellation.
- gRPC agent registration.

## 13.1 Historical Test Results for Week 1 and Week 2

The Week 1–2 review documentation recorded the following test result:

| Metric | Reported result |
|---|---:|
| Tests run | 33 |
| Failures | 0 |
| Errors | 0 |
| Skipped | 0 |
| Build result | BUILD SUCCESS |

This was the reported test result at the earlier Week 1–2 review snapshot.

## 13.2 Later Test Results

After additional Week 3 Day 4 implementation, the complete regression suite was reported as:

| Metric | Reported result |
|---|---:|
| Tests run | 35 |
| Failures | 0 |
| Errors | 0 |
| Skipped | 0 |
| Build result | BUILD SUCCESS |

These later results should not be presented as the original Week 1–2 test count.

## 13.3 HTTP Benchmark

The previously reported local benchmark included:

- 100 requests launched.
- 100 successful responses.
- 100 responses identified as Virtual Thread responses.
- Peak observed concurrency: 100.
- Client errors: 0.

This proves the reported 100-request local benchmark only.

It does not demonstrate 10,000 simultaneous HTTP requests, 10,000 agent executions or 10,000 concurrent connections.

## 13.4 Structured Concurrency Verification

A previous test demonstrated 2,000 child tasks under one Structured Concurrency scope.

This is evidence for that particular child-task test scenario, not a 2,000-client HTTP benchmark.

## 13.5 Redis Locking Verification

Previously reported checks include:

- Two independent clients competing for a lock.
- One client acquiring the lock successfully.
- The second client being prevented from acquiring the same lock.
- A wrong-owner release being rejected.
- A correct-owner release succeeding.

## 13.6 Redis Pub/Sub Verification

Previously reported checks include two independent subscribers receiving the same valid agent-registration JSON event.

During the review, show current logs or test output wherever possible.

# 14. GITHUB WORKFLOW AND REPOSITORY CONTROLS

Repository:

https://github.com/rc-cherry29/zaalima-agent-orchestrator

Default branch:

`master`

The repository uses a branch protection ruleset named `Zaalima-Master-Branch-Protection`.

The ruleset includes:

- Branch deletion protection.
- Non-fast-forward update protection.
- Required signed commits.
- No configured bypass actors.

The development checkpoint procedure is:

1. Complete the implementation.
2. Run the required tests.
3. Inspect the modified files.
4. Review the final Git diff.
5. Create a meaningful signed commit.
6. Push the commit to GitHub.
7. Verify that the remote commit SHA matches the local SHA.
8. Confirm that the working tree is clean.
9. Record the commit ID and test result.

For this project, the developer works individually. The project SOP permits direct commits to the default branch for solo development.

# 15. LIMITATIONS AND CURRENT SCOPE

The following limitations should be communicated honestly during the review.

1. The 10,000-concurrent-connection target has not been benchmarked on the available development laptop.
2. The reported HTTP benchmark covers 100 requests.
3. The Redis Pub/Sub subscriber currently logs received events; application-specific event processing is pending.
4. Structured Concurrency uses Java preview APIs, requiring preview-feature support during compilation and execution.
5. The load-balancing implementation is a foundational utilization-based approach rather than a complete production scheduler.
6. The distributed lock has TTL and owner-token validation, but lock renewal and fencing-token support are not implemented.
7. The project currently uses Spring Boot 4.2.0 although the initial project brief referred to Spring Boot 3.
8. The current local testing environment is not equivalent to a production multi-machine high-availability deployment.
9. Later remote Agent Runtime integration was implemented during Week 3 and should be distinguished from the original Week 1–2 scope.

# 16. FUTURE SCOPE

Possible improvements include:

1. Durable event processing using Redis Streams or another message broker.
2. Better handling of agent and orchestrator node failures.
3. Task recovery and retry mechanisms.
4. Lock renewal and fencing tokens.
5. More advanced scheduling policies and configurable agent capacity.
6. Metrics dashboards and observability.
7. Repeatable high-concurrency testing in a dedicated environment.
8. Deployment to a multi-machine or cloud environment.
9. More end-to-end testing for distributed cancellation and failure scenarios.
10. Production-grade security and secret management.

These enhancements should be treated as future work unless they are implemented and verified.

# 17. CONCLUSION

The first two weeks established the core backend and distributed-coordination foundations for the High-Concurrency Autonomous Agent Orchestrator.

Week 1 focused on the Java 21 Spring Boot application, Virtual Threads, REST APIs, gRPC and the layered backend architecture.

Week 2 introduced Structured Concurrency, Redis-backed agent and task state, Redis Pub/Sub, distributed locking, utilization-based load balancing and task-slot reservation.

Together, these components provide a foundation for coordinating concurrent autonomous-agent workloads across multiple orchestrator instances.

The project demonstrates practical understanding of modern Java concurrency, backend API development, distributed state management and resource coordination.

The review should emphasize implemented features and available test evidence while clearly distinguishing demonstrated results from performance targets and future enhancements.

# APPENDIX A — IMPORTANT SOURCE FILES

| Area | Source location |
|---|---|
| Application entry point | `src/main/java/com/zaalima/orchestrator/ZaalimaAgentOrchestratorApplication.java` |
| Virtual Thread configuration | `src/main/java/com/zaalima/orchestrator/config/VirtualThreadConfig.java` |
| Task concurrency configuration | `src/main/java/com/zaalima/orchestrator/config/TaskConcurrencyConfig.java` |
| Redis configuration | `src/main/java/com/zaalima/orchestrator/config/RedisConfig.java` |
| Security configuration | `src/main/java/com/zaalima/orchestrator/config/SecurityConfig.java` |
| Agent REST API | `src/main/java/com/zaalima/orchestrator/controller/AgentController.java` |
| Task REST API | `src/main/java/com/zaalima/orchestrator/controller/TaskController.java` |
| Benchmark API | `src/main/java/com/zaalima/orchestrator/controller/BenchmarkController.java` |
| Agent service | `src/main/java/com/zaalima/orchestrator/service/AgentService.java` |
| Task execution | `src/main/java/com/zaalima/orchestrator/service/TaskExecutionService.java` |
| Load balancing | `src/main/java/com/zaalima/orchestrator/service/LoadBalancerService.java` |
| Node metrics | `src/main/java/com/zaalima/orchestrator/entity/NodeMetrics.java` |
| Distributed lock | `src/main/java/com/zaalima/orchestrator/service/DistributedLockService.java` |
| Agent Redis repository | `src/main/java/com/zaalima/orchestrator/repository/AgentRepository.java` |
| Task Redis repository | `src/main/java/com/zaalima/orchestrator/repository/TaskRepository.java` |
| gRPC service definition | `src/main/proto/agent_service.proto` |
| gRPC implementation | `src/main/java/com/zaalima/orchestrator/grpc/AgentGrpcService.java` |
| gRPC authentication | `src/main/java/com/zaalima/orchestrator/grpc/GrpcAuthenticationInterceptor.java` |
| Redis publisher | `src/main/java/com/zaalima/orchestrator/messaging/AgentEventPublisher.java` |
| Redis subscriber | `src/main/java/com/zaalima/orchestrator/messaging/AgentEventSubscriber.java` |
| Application properties | `src/main/resources/application.properties` |
| Docker configuration | `docker-compose.yml` |
| Main Maven configuration | `pom.xml` |

# APPENDIX B — SUGGESTED LIVE REVIEW DEMONSTRATION

The following sequence is recommended for a practical review.

| Order | Demonstration | What it proves |
|---:|---|---|
| 1 | Show project folder structure | Layered application architecture |
| 2 | Show Spring Boot application entry point | Backend initialization |
| 3 | Run VirtualThreadDemo | Virtual Thread execution |
| 4 | Show TaskConcurrencyConfig | Semaphore-based concurrency control |
| 5 | Register an agent through REST | Agent registration |
| 6 | Retrieve agent information | REST retrieval |
| 7 | Explain agent_service.proto and AgentGrpcService | gRPC implementation |
| 8 | Run gRPC integration test | gRPC functionality and authentication |
| 9 | Show agent records in Redis | Shared state storage |
| 10 | Retrieve the agent from the second orchestrator | Shared state across instances |
| 11 | Show Redis Pub/Sub logs | Event publishing and receiving |
| 12 | Explain LoadBalancerService | Utilization-based agent selection |
| 13 | Run DistributedLockServiceTest | Lock acquisition and owner validation |
| 14 | Run LoadBalancerServiceTest | Agent-selection logic |
| 15 | Run StructuredConcurrencyTest | Child-task coordination |
| 16 | Explain task status management | Task lifecycle |
| 17 | Run the full Maven test suite | Regression verification |
| 18 | Explain limitations and future scope | Engineering awareness |

# APPENDIX C — REVIEW PRESENTATION SCRIPT

## Opening

"My project is a High-Concurrency Autonomous Agent Orchestrator developed using Java 21, Spring Boot and Redis.

The main objective is to register multiple autonomous agents, accept tasks, identify available agents and coordinate task execution efficiently.

The project explores Virtual Threads and Structured Concurrency for concurrent execution, while Redis provides shared state and distributed coordination."

## Week 1 Summary

"During Week 1, I established the backend infrastructure using Java 21 and Spring Boot.

I configured Virtual Threads for lightweight concurrent execution, developed REST APIs for agent registration and management, and implemented a gRPC service using Protocol Buffers.

I also established separate controller, service and repository layers."

## Week 2 Summary

"During Week 2, I focused on distributed coordination and task management.

I implemented Structured Concurrency for managing related child tasks, Redis-backed agent and task storage, Redis Pub/Sub event publication, distributed locking with owner-token validation and utilization-based load balancing.

I also introduced atomic task-slot reservation to prevent agents from exceeding their configured concurrency capacity."

## Final Summary

"The first two development weeks established the backend and distributed-coordination foundation of the project. The next development stages build on these components to support multi-instance deployment, remote agent execution, improved reliability and higher concurrency testing."