package com.shrinivas.healthcare_file_processing_service.config;

import com.shrinivas.healthcare_file_processing_service.exception.InvalidEventException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.kafka.config.TopicBuilder;

import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;

import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import org.springframework.util.backoff.FixedBackOff;

import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    @Bean
    public NewTopic fileUploadedDltTopic(

            @Value("${app.kafka.topics.file-uploaded-dlt.name}")
            String topicName,

            @Value("${app.kafka.topics.file-uploaded-dlt.partitions:3}")
            int partitions,

            @Value("${app.kafka.topics.file-uploaded-dlt.replicas:1}")
            int replicas
    ) {

        return TopicBuilder.name(topicName)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }


    @Bean
    public ProducerFactory<?, ?> kafkaProducerFactory(KafkaProperties kafkaProperties) {
//        Spring Boot binds kafka YAML properties to its KafkaProperties object.

        Map<String, Object> producerProperties = kafkaProperties.buildProducerProperties();

        Map<Class<?>, Serializer<?>> keySerializers = new LinkedHashMap<>();
//        A LinkedHashMap preserves insertion order, we want more specific types registered before general types.

        keySerializers.put(byte[].class, new ByteArraySerializer());
//        invalid json

        keySerializers.put(String.class, new StringSerializer());

        Map<Class<?>, Serializer<?>> valueSerializers = new LinkedHashMap<>();

        valueSerializers.put(byte[].class, new ByteArraySerializer());
//        invalid json

//        valueSerializers.put(Object.class, new JacksonJsonSerializer<>());
        valueSerializers.put(Object.class,
                new JacksonJsonSerializer<Object>().noTypeInfo());

        return new DefaultKafkaProducerFactory<Object, Object>(
                producerProperties,
                new DelegatingByTypeSerializer(keySerializers, true),
                new DelegatingByTypeSerializer(valueSerializers, true)
        );
    }


    @Bean
    public DefaultErrorHandler kafkaErrorHandler(

            KafkaTemplate<Object, Object> kafkaTemplate,

            @Value("${app.kafka.topics.file-uploaded-dlt.name}")
            String deadLetterTopic,

            @Value("${app.kafka.consumer.retry.interval-ms:2000}")
            long retryInterval,

            @Value("${app.kafka.consumer.retry.max-retries:3}")
            long maxRetries
    ) {

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                    kafkaTemplate,
                    (record, exception) ->
                            new TopicPartition(deadLetterTopic, record.partition())
            );
//        record.partition()->mapping the nth partition of the source topic to the nth partition of the dlt.

        recoverer.setFailIfSendResultIsError(true);
//      event set as failed if we are not able to publish to DLT

        FixedBackOff backOff = new FixedBackOff(retryInterval, maxRetries);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.addNotRetryableExceptions(InvalidEventException.class);

        return errorHandler;
    }
}