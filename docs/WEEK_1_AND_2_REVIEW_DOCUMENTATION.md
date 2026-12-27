# High-Concurrency Autonomous Agent Orchestrator
## Week 1 & Week 2 Project Review Documentation

**Organization:** Zaalima Development Pvt. Ltd.  
**Project:** High-Concurrency Autonomous Agent Orchestrator  
**Review period:** Week 1 and Week 2  
**Technology baseline:** Java 21, Spring Boot, Redis, REST, gRPC, Docker  
**Document purpose:** Explain the work completed, the architecture implemented, the verification performed, and the current limitations for the Week 1 & 2 review.

---

## 1. Executive Summary

The High-Concurrency Autonomous Agent Orchestrator is a backend application designed to register autonomous agents, accept tasks, select an available agent, and coordinate task execution across orchestrator instances. The project explores Java 21 concurrency features and distributed coordination using Redis.

During the first two weeks, the implementation established the Spring Boot application, agent registration interfaces, virtual-thread execution support, task orchestration foundations, Redis-backed shared state, Redis Pub/Sub event publication, distributed locking, and load-balancing logic. REST is used for HTTP-based interaction, while gRPC provides a separate agent-registration interface.

The project is a learning and demonstration implementation. Its current results should be presented accurately: local tests and a 100-request HTTP benchmark have been reported as successful, while the 10,000-concurrent-connection target has not been verified on the available laptop. The 10K figure is therefore a target for a suitable test environment, not a demonstrated result.

## 2. Problem Statement

A conventional thread-per-request approach can become resource-intensive when a backend must handle many concurrent, I/O-bound agent workflows. An orchestrator also needs to coordinate work across more than one application instance without relying only on in-memory state.

The project addresses these learning objectives:

- Explore Java 21 Virtual Threads for lightweight concurrent task handling.
- Use Structured Concurrency to group related child tasks under a parent task.
- Provide REST and gRPC interfaces for agent registration and task operations.
- Store shared agent and task information in Redis so multiple orchestrator instances can access common state.
- Use Redis atomic operations and distributed locks to coordinate shared resources.
- Select agent nodes using utilization information and available task capacity.

## 3. Objectives and Week-wise Scope

### 3.1 Week 1 objectives

1. Establish the Spring Boot backend using Java 21.
2. Enable virtual-thread support for request handling and task execution.
3. Create REST APIs for agent registration and management.
4. Define a gRPC service for agent registration.
5. Establish the repository and branch-management workflow, including required signed commits and protected default branch rules.

### 3.2 Week 2 objectives

1. Introduce Structured Concurrency for grouped task execution.
2. Add Redis-backed shared agent and task state.
3. Publish agent-registration events using Redis Pub/Sub.
4. Implement Redis-based distributed lock acquisition and owner-checked release.
5. Add agent selection and task-slot reservation logic.
6. Establish foundational concurrency tests and demonstrations.

## 4. Technology Stack

| Technology | Role in the project |
|---|---|
| Java 21 | Main programming language and concurrency runtime |
| Spring Boot | Application framework and dependency management |
| Spring Web MVC | REST endpoints |
| Spring gRPC | gRPC server integration |
| Java Virtual Threads | Lightweight thread-per-task execution model |
| Structured Concurrency (preview API) | Grouping and managing related child tasks |
| Redis | Shared agent/task state, counters, locks and Pub/Sub |
| Resilience4j | Bulkhead and circuit-breaker protection around Redis lock acquisition |
| Maven | Build and dependency management |
| Docker Compose | Local multi-instance application and Redis environment |
| JUnit / Spring test support | Automated testing |

**Version note:** The current `pom.xml` declares Spring Boot `4.2.0` and Java `21`, and enables Java preview features. The original Week 1 brief referred to Spring Boot 3. This difference should be confirmed with the project mentor and documented as an implementation-version choice. Do not describe the current project as Spring Boot 3 unless the build is changed accordingly.

## 5. High-Level System Architecture

The application has two main orchestrator instances that can use a shared Redis service. Each instance exposes HTTP and gRPC interfaces. Redis provides shared state and coordination between instances.

```text
                 REST Client / Agent Client
                           |
             +-------------+-------------+
             |                           |
      Orchestrator Node 1          Orchestrator Node 2
       HTTP :8080                    HTTP :8081
       gRPC :9090                    gRPC :9091
             |                           |
             +-------------+-------------+
                           |
                  Shared Redis 7
          +----------------+----------------+
          |                |                |
      Agent data       Task data       Lock keys /
      and indexes      and indexes     slot counters
          |
      Redis Pub/Sub
       agent-events
```

The diagram represents the configured local multi-instance environment. It does not imply that a production-grade high-availability deployment or 10K load test has been completed.

### 5.1 Main request flow

1. A client sends an agent-registration or task request to an orchestrator instance.
2. The controller validates and forwards the request to the appropriate service.
3. The service applies business rules and accesses the repository.
4. Redis stores shared state or performs an atomic coordination operation.
5. For automatic task submission, the load balancer selects an eligible agent and reserves a task slot.
6. The task execution service coordinates task execution and updates task status.
7. An agent-registration event can be published to the Redis `agent-events` channel.
8. The API returns the result or an appropriate error response.

## 6. Component and Class Responsibilities

### 6.1 Application configuration

| Class | Responsibility |
|---|---|
| `ZaalimaAgentOrchestratorApplication` | Spring Boot application entry point |
| `VirtualThreadConfig` | Creates a virtual-thread-per-task `ExecutorService` |
| `TaskConcurrencyConfig` | Creates a semaphore using `task.max-concurrent` |
| `RedisConfig` | Configures the Redis Pub/Sub topic and listener container |
| `SecurityConfig` | Configures the HTTP security filter chain |
| `ApiTokenAuthenticationFilter` | Validates the configured API token for protected HTTP requests |

The virtual-thread executor is created using `Executors.newVirtualThreadPerTaskExecutor()`. The task semaphore provides a separate concurrency limit; virtual threads do not remove the need for application-level resource limits.

### 6.2 REST controllers

| Controller | Main responsibility |
|---|---|
| `AgentController` | HTTP endpoints for registering, retrieving and listing agents |
| `TaskController` | HTTP endpoints for submitting tasks, automatic task submission, retrieving task status and requesting cancellation |
| `BenchmarkController` | Internal benchmark endpoints for holding requests and reading/resetting benchmark statistics |

The benchmark controller is conditional and intended for controlled performance experiments. It should not be exposed publicly in a production deployment.

### 6.3 Services

| Service | Main responsibility |
|---|---|
| `AgentService` | Agent registration, lookup and basic agent-related operations |
| `TaskExecutionService` | Task submission, execution coordination, task status handling and cancellation |
| `LoadBalancerService` | Selects an eligible agent using utilization score and can reserve a Redis task slot |
| `DistributedLockService` | Acquires and releases Redis distributed locks using owner tokens |

`TaskExecutionService` is the central task workflow service. It uses the configured virtual-thread executor and Structured Concurrency functionality. Its implementation also manages task execution resources and status transitions.

### 6.4 Redis repositories

**AgentRepository**
- Stores agent records in Redis.
- Maintains an agent index.
- Supports lookup and listing.
- Uses Redis Lua scripts for atomic agent creation and task-slot reservation/release.

**TaskRepository**
- Stores task records and maintains a task index.
- Retrieves task records and lists.
- Uses Lua scripts to perform guarded task status transitions and cancellation operations.

The Lua scripts execute on Redis as atomic operations. This is important because separate orchestrator instances may attempt to update the same shared state concurrently.

### 6.5 gRPC

The Protocol Buffers definition is in `src/main/proto/agent_service.proto`.

It defines:
- `AgentService`
- `RegisterAgent` RPC
- `AgentRegistrationRequest` containing agent ID, name and endpoint
- `AgentRegistrationResponse` containing agent ID, message and success flag

`AgentGrpcService` implements the generated gRPC service and delegates registration to `AgentService`. `GrpcAuthenticationInterceptor` provides the gRPC authentication interception point.

### 6.6 Messaging

`AgentEventPublisher` serializes an agent-registration event and publishes it to the Redis channel `agent-events`. The event includes the event type, agent ID, agent name, endpoint and timestamp.

`AgentEventSubscriber` receives messages from the channel and currently logs the received payload. Business event handling is not yet implemented. Therefore, the accurate description is that event publication and subscriber delivery plumbing are present, while downstream event processing remains future work.

### 6.7 Concurrency demonstration classes

The `executor` package contains demonstration and comparison classes:
- `ConcurrencyBenchmarkDemo`
- `ThreadComparisonDemo`
- `VirtualThreadDemo`

These support learning and demonstration of thread models. They should be distinguished from the core production request/task workflow.

## 7. Key Implementation Concepts

### 7.1 Virtual Threads

Virtual Threads are lightweight threads managed by the Java runtime. They are useful for applications that have many tasks which spend time waiting for I/O. The project configures a virtual-thread-per-task executor and enables Spring's virtual-thread support for request handling.

Virtual Threads do not automatically make CPU-bound work faster and do not replace limits on database, Redis, network or downstream-agent capacity.

### 7.2 Structured Concurrency

Structured Concurrency treats related child tasks as a unit within a parent task scope. It makes the lifetime and outcome of child tasks easier to coordinate.

The project uses Java's preview Structured Concurrency API, so the JVM and compiler are configured with preview-feature support. The configured child-task count is `task.structured.subtask-count=3`.

### 7.3 Redis shared state

Redis is used to hold agent and task records and indexes. This allows multiple orchestrator instances to access shared state rather than depending solely on local Java maps.

### 7.4 Redis distributed locking

The lock service uses a key prefix `zaalima:lock:` and attempts to create a lock with a unique owner token and an expiry duration. Acquisition uses Redis `SET`-if-absent semantics with expiry. Release uses a Lua script that deletes the lock only when the stored owner token matches the caller's token.

This owner check prevents one client from deleting a lock acquired by another client. The lock has a TTL, so it can expire if the owner stops running. Lock renewal and fencing-token mechanisms are not described as implemented features in this review.

### 7.5 Load balancing and slot reservation

The load balancer filters out offline agents, calculates a utilization score using CPU, memory and active task count, and prefers the least-utilized eligible agent. The reservation path attempts to reserve a task slot in Redis before returning the selected agent.

This is a foundational load-balancing approach. It should not be described as a complete production scheduler with health-aware routing, queue fairness or adaptive capacity unless those features are added and tested.

## 8. Configuration and Local Execution

### 8.1 Important configuration values

| Property | Current value / source | Meaning |
|---|---|---|
| `java.version` | `21` in `pom.xml` | Java language/runtime baseline |
| Spring Boot | `4.2.0` in `pom.xml` | Framework version currently declared |
| `task.max-concurrent` | `10` | Semaphore limit for concurrent tasks |
| `task.structured.subtask-count` | `3` | Configured child-task count |
| `spring.threads.virtual.enabled` | `true` | Enables Spring virtual-thread support |
| `spring.grpc.server.port` | `9090` | gRPC port for the default instance |
| `spring.data.redis.host` | `${REDIS_HOST:localhost}` | Redis host |
| `spring.data.redis.port` | `6379` | Redis port |
| `app.security.api-token` | `${APP_API_TOKEN}` | API token supplied through environment |

The Tomcat settings include a maximum connection configuration of 12,000 and an accept queue of 1,000. These are server configuration values, not evidence that the application has successfully processed 12,000 concurrent requests.

### 8.2 Local services

The supplied Docker Compose configuration defines two orchestrator instances and Redis:
- Orchestrator instance 1: HTTP port `8080`, gRPC port `9090`.
- Orchestrator instance 2: HTTP port `8081`, gRPC port `9091`.
- Redis: port `6379`.

### 8.3 Run procedure

1. Install a compatible JDK 21 distribution.
2. Install Docker Desktop or a compatible Docker Engine with Compose.
3. Set the required `APP_API_TOKEN` environment variable.
4. Start the services using the repository's Docker Compose file.
5. Confirm Redis and both application instances are running.
6. Use the API guide and gRPC client tooling to exercise the endpoints.
7. Stop the services after testing.

The exact command and environment-variable syntax can vary by shell and operating system. The project README should be used alongside this review document for machine-specific setup.

## 9. Testing and Verification

The project contains automated tests for:
- Spring application context startup.
- Agent service behavior.
- Redis distributed lock behavior.
- Load-balancer behavior.
- Structured Concurrency behavior.
- Task cancellation behavior.
- gRPC agent-registration integration.

### 9.1 Reported test result

The developer previously ran the Maven test suite locally and reported:

| Metric | Reported result |
|---|---:|
| Tests run | 33 |
| Failures | 0 |
| Errors | 0 |
| Skipped | 0 |
| Build result | `BUILD SUCCESS` |

This is a previously reported local result, not a fresh test execution performed while preparing this document. Re-run the tests before the review if the source has changed.

### 9.2 Reported HTTP benchmark

A local benchmark was previously reported with:
- 100 requests launched.
- 100 successful responses.
- 100 responses identified as virtual-thread responses.
- Peak observed concurrency: 100.
- Client errors: 0.

This demonstrates the reported 100-request local test only. It does not establish a 10,000-connection or 10,000-task benchmark.

### 9.3 Structured Concurrency test

A previous test run was reported to have completed 2,000 child tasks under one Structured Concurrency scope. This is a test result for that test scenario, not a claim that 2,000 independent HTTP clients or agent workflows were sustained simultaneously.

### 9.4 Redis coordination checks

Previously reported checks include:
- Two independent clients contending for a lock, with one successful acquisition.
- A release attempt using the wrong owner token being rejected.
- Release using the correct owner token succeeding.
- Two independent subscribers receiving the same valid Pub/Sub event.

These results should be supported with current console output or test reports during the review demonstration.

## 10. Week 1 & 2 Deliverables Assessment

| Planned area | Current implementation / evidence | Review position |
|---|---|---|
| Spring Boot backend and Java 21 | Maven project declares Java 21 and Spring Boot 4.2.0 | Implemented; confirm Spring Boot version difference against original brief |
| Virtual Threads | Virtual-thread executor and Spring virtual-thread setting | Implemented |
| REST agent registration | Agent controller and service | Implemented |
| gRPC agent registration | Proto definition and gRPC service | Implemented |
| Branch-management protocol | Protected `master` branch and active repository ruleset | Verified in repository settings |
| Required signed commits | Active required-signatures rule; sampled commits verified | Verified for sampled commits |
| Structured Concurrency | Task execution integration and tests | Implemented; preview API |
| Redis Pub/Sub | Agent-registration publisher and subscriber listener | Basic plumbing implemented; subscriber business processing pending |
| Redis distributed locking | TTL-based lock with owner-token checked Lua release | Implemented |
| Foundational concurrency models | Virtual-thread and thread-comparison demonstrations | Implemented |
| 10K concurrency benchmark | Not run on current laptop | Target not yet verified |

## 11. GitHub Workflow and Repository Controls

The repository's default branch is `master`. The active ruleset named `Zaalima-Master-Branch-Protection` applies to `refs/heads/master` and includes:
- Branch deletion protection.
- Non-fast-forward update protection.
- Required commit signatures.
- No configured bypass actors.

Sampled recent commits were reported as cryptographically verified. The ruleset and sampled commit checks were inspected previously; they should be rechecked if repository settings or collaborators change.

The daily development checkpoint should include:
1. Run the test suite.
2. Review the changed files.
3. Create a meaningful commit.
4. Push to the remote repository.
5. Verify that the remote commit SHA matches the local commit SHA.
6. Record the commit ID and test result.

## 12. Limitations and Current Scope

The following limitations should be stated openly during the review:

1. The 10,000-concurrent-connection target has not been benchmarked on the available laptop.
2. The reported local HTTP benchmark covers 100 concurrent requests.
3. Redis Pub/Sub subscriber currently logs events; application-specific event processing is pending.
4. The project uses Java preview Structured Concurrency APIs, so runtime and compiler preview flags are required.
5. The current load-balancing and distributed-locking implementation is a foundational demonstration, not a claim of production-grade fault tolerance.
6. The current build uses Spring Boot 4.2.0 although the initial Week 1 description mentioned Spring Boot 3; confirm the expected version with the mentor.
7. A Redis lock TTL is present, but lock renewal and fencing-token support are not claimed.

## 13. Future Scope

Possible future improvements, beyond the Week 1 & 2 review scope, include:
- Durable event processing using Redis Streams or another message broker.
- Better handling of node failure and task recovery.
- Lock renewal and fencing tokens where required by the workload.
- Configurable per-agent capacity and richer scheduling policies.
- Metrics dashboards and repeatable load testing on dedicated infrastructure.
- Deployment to a cloud or multi-machine test environment for higher concurrency experiments.
- More end-to-end tests covering cross-node cancellation and failure scenarios.

These are future enhancements, not completed Week 1 & 2 deliverables.

## 14. Conclusion

The first two weeks established the core backend and distributed-coordination foundations for the High-Concurrency Autonomous Agent Orchestrator. The implementation includes Java 21 Virtual Thread support, REST and gRPC agent registration, Structured Concurrency-based task coordination, Redis-backed agent and task repositories, Redis Pub/Sub event publication, distributed locking and basic load balancing.

The project is appropriate to present as a fresher-level implementation because it demonstrates a broad set of relevant backend and concurrency concepts. The review should emphasize the working features and the evidence available, while clearly identifying the 10K benchmark and unfinished Pub/Sub event processing as limitations or future work.

---

## Appendix A — Key Source Locations

| Area | Source location |
|---|---|
| Application entry point | `src/main/java/com/zaalima/orchestrator/ZaalimaAgentOrchestratorApplication.java` |
| Virtual-thread configuration | `config/VirtualThreadConfig.java` |
| Task concurrency configuration | `config/TaskConcurrencyConfig.java` |
| Agent REST API | `controller/AgentController.java` |
| Task REST API | `controller/TaskController.java` |
| Benchmark API | `controller/BenchmarkController.java` |
| Agent service | `service/AgentService.java` |
| Task execution | `service/TaskExecutionService.java` |
| Load balancing | `service/LoadBalancerService.java` |
| Distributed lock | `service/DistributedLockService.java` |
| Agent Redis repository | `repository/AgentRepository.java` |
| Task Redis repository | `repository/TaskRepository.java` |
| gRPC service definition | `src/main/proto/agent_service.proto` |
| gRPC implementation | `grpc/AgentGrpcService.java` |
| Redis publisher | `messaging/AgentEventPublisher.java` |
| Redis subscriber | `messaging/AgentEventSubscriber.java` |
| Application properties | `src/main/resources/application.properties` |

## Appendix B — Suggested Review Demonstration

1. Show the project structure and explain the controller-service-repository flow.
2. Register an agent through REST.
3. Register an agent through gRPC.
4. Show the agent record in Redis or retrieve it through the API.
5. Submit a task and retrieve its status.
6. Demonstrate automatic agent selection and task-slot reservation.
7. Explain the distributed lock owner-token check.
8. Show the Redis Pub/Sub registration event.
9. Run the automated tests and show the current test report.
10. Present the 100-request benchmark as the locally verified result and explain why the 10K target requires dedicated infrastructure.