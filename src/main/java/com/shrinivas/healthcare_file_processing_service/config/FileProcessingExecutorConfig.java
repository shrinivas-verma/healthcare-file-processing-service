package com.shrinivas.healthcare_file_processing_service.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.util.concurrent.ThreadPoolExecutor;

@Configuration
@EnableScheduling
public class FileProcessingExecutorConfig {

    @Bean("fileProcessingExecutor")
    public ThreadPoolTaskExecutor fileProcessingExecutor(
            @Value("${app.processing.executor.worker-count:3}") int workerCount,

            @Value("${app.processing.executor.shutdown-timeout-seconds:30}") int shutdownTimeout
    ) {

        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();

        executor.setCorePoolSize(workerCount);
        executor.setMaxPoolSize(workerCount);

        executor.setQueueCapacity(0);

        executor.setThreadNamePrefix("file-processing-worker-");

//        callerRunsPolicy,DiscardPolicy,DiscardOldestPolicy-> other policies
//        Throws exception if task is not successfully submitted
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());

        executor.setWaitForTasksToCompleteOnShutdown(true);

        executor.setAwaitTerminationSeconds(shutdownTimeout);

        return executor;
    }


    @Bean("fileProcessingLeaseScheduler")
    public ThreadPoolTaskScheduler fileProcessingLeaseScheduler(
            @Value("${app.processing.lease.scheduler-thread-count:2}") int schedulerThreadCount
    ) {

        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();

        scheduler.setPoolSize(schedulerThreadCount);

        scheduler.setThreadNamePrefix("file-processing-lease-");

        scheduler.setRemoveOnCancelPolicy(true);

        return scheduler;
    }
}