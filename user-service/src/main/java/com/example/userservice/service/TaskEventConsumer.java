package com.example.userservice.service;

import com.example.userservice.model.TaskEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class TaskEventConsumer {
    private static final Logger logger = LoggerFactory.getLogger(TaskEventConsumer.class);

    @KafkaListener(topics = "task-events", groupId = "user-service-group")
    public void consumeTaskEvent(TaskEvent event) {
        logger.info("Received task event: {}", event);

        switch (event.getEventType()) {
            case "TASK_CREATED":
                handleTaskCreated(event);
                break;
            case "TASK_UPDATED":
                handleTaskUpdated(event);
                break;
            case "TASK_ASSIGNED":
                handleTaskAssigned(event);
                break;
            case "TASK_COMPLETED":
                handleTaskCompleted(event);
                break;
            default:
                logger.warn("Unknown event type: {}", event.getEventType());
        }
    }

    private void handleTaskCreated(TaskEvent event) {
        logger.info("Processing TASK_CREATED event for task ID: {}", event.getTaskId());
        // Add your business logic here
        // For example: update user's task count, send notification, etc.
    }

    private void handleTaskUpdated(TaskEvent event) {
        logger.info("Processing TASK_UPDATED event for task ID: {}", event.getTaskId());
        // Add your business logic here
    }

    private void handleTaskAssigned(TaskEvent event) {
        logger.info("Processing TASK_ASSIGNED event - Task ID: {}, Assigned to User ID: {}",
                event.getTaskId(), event.getAssignedUserId());
        // Add your business logic here
        // For example: notify the assigned user, update user's assigned tasks, etc.
    }

    private void handleTaskCompleted(TaskEvent event) {
        logger.info("Processing TASK_COMPLETED event for task ID: {}", event.getTaskId());
        // Add your business logic here
    }
}
