package com.shrinivas.healthcare_file_processing_service.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;

import java.util.concurrent.ThreadPoolExecutor;

@Configuration
@EnableScheduling
public class FileProcessingExecutorConfig implements SchedulingConfigurer {

    private final int pollingShutdownTimeoutSeconds;

    public FileProcessingExecutorConfig(@Value("${app.processing.scheduler.shutdown-timeout-seconds:10}") int pollingShutdownTimeoutSeconds) {
        if (pollingShutdownTimeoutSeconds < 0) {
            throw new IllegalArgumentException("Polling shutdown timeout cannot be negative");
        }
        this.pollingShutdownTimeoutSeconds = pollingShutdownTimeoutSeconds;
    }


    @Bean("fileProcessingExecutor")
    @DependsOn("fileProcessingLeaseScheduler")
    public ThreadPoolTaskExecutor fileProcessingExecutor(@Value("${app.processing.executor.worker-count:3}") int workerCount, @Value("${app.processing.executor.shutdown-timeout-seconds:30}") int shutdownTimeout) {
        if (workerCount <= 0) {
            throw new IllegalArgumentException("Worker count must be positive");
        }
        if (shutdownTimeout < 0) {
            throw new IllegalArgumentException("Worker shutdown timeout cannot be negative");
        }

        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(workerCount);
        executor.setMaxPoolSize(workerCount);
        executor.setQueueCapacity(0);
        executor.setThreadNamePrefix("file-processing-worker-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(shutdownTimeout);
        return executor;
    }


    @Bean("fileProcessingLeaseScheduler")
    public ThreadPoolTaskScheduler fileProcessingLeaseScheduler(@Value("${app.processing.lease.scheduler-thread-count:2}") int schedulerThreadCount, @Value("${app.processing.lease.shutdown-timeout-seconds:10}") int leaseShutdownTimeout) {
        if (schedulerThreadCount <= 0) {
            throw new IllegalArgumentException("Lease scheduler thread count must be positive");
        }
        if (leaseShutdownTimeout < 0) {
            throw new IllegalArgumentException("Lease scheduler shutdown timeout cannot be negative");
        }

        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(schedulerThreadCount);
        scheduler.setThreadNamePrefix("file-processing-lease-");
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(leaseShutdownTimeout);
        return scheduler;
    }


    @Bean("fileProcessingPollingScheduler")
    public ThreadPoolTaskScheduler fileProcessingPollingScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("file-processing-poller-");
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(pollingShutdownTimeoutSeconds);
        return scheduler;
    }


    @Override
    public void configureTasks(ScheduledTaskRegistrar taskRegistrar) {
        // Because @Configuration defaults to proxyBeanMethods = true, this returns the singleton Spring bean.
        taskRegistrar.setTaskScheduler(fileProcessingPollingScheduler());
    }
}
