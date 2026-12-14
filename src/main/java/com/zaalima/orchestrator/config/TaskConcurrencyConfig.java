
package com.zaalima.orchestrator.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.Semaphore;

@Configuration
public class TaskConcurrencyConfig {

    @Bean
    public Semaphore taskSemaphore(
            @Value("${task.max-concurrent:10}") int maxConcurrentTasks) {

        if (maxConcurrentTasks <= 0) {
            throw new IllegalArgumentException(
                    "Maximum concurrent tasks must be greater than zero"
            );
        }

        return new Semaphore(maxConcurrentTasks);
    }
}
