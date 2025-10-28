package com.example.taskservice.service;


import com.example.taskservice.model.TaskEvent;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;

@Service
public class TaskEventProducer {

    private static final Logger logger = LoggerFactory.getLogger(TaskEventProducer.class);
    private static final String TOPIC = "task-events";

    private final KafkaTemplate<String, TaskEvent> kafkaTemplate;

    public TaskEventProducer(KafkaTemplate<String, TaskEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendTaskEvent(TaskEvent event) {
        String key = event.getEventType() + "-" + event.getTaskId();

        logger.info("Publishing event: {} with key: {}", event, key);

        CompletableFuture<SendResult<String, TaskEvent>> future =
                kafkaTemplate.send(TOPIC, key, event);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info("Sent event with offset=[{}]",
                        result.getRecordMetadata().offset());
            } else {
                logger.error("Unable to send event due to: {}",
                        ex.getMessage(), ex);
            }
        });
    }
}