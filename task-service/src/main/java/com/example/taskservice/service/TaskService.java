package com.example.taskservice.service;

import com.example.taskservice.model.Task;
import com.example.taskservice.model.TaskEvent;
import com.example.taskservice.repository.TaskRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Service
public class TaskService {
    private final TaskRepository taskRepository;
    private final TaskEventProducer eventProducer;

    public TaskService(TaskRepository taskRepository, TaskEventProducer eventProducer) {
        this.taskRepository = taskRepository;
        this.eventProducer = eventProducer;
    }

    @Transactional
    public Task createTask(Task task) {
        Task savedTask = taskRepository.save(task);

        // Send event to Kafka
        TaskEvent event = new TaskEvent(
                "TASK_CREATED",
                savedTask.getId(),
                savedTask.getTitle(),
                savedTask.getDescription(),
                savedTask.getAssignedUserId(),
                savedTask.getStatus(),
                LocalDateTime.now()
        );
        eventProducer.sendTaskEvent(event);

        return savedTask;
    }

    @Transactional
    public Task updateTask(Long id, Task taskDetails) {
        Task task = taskRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Task not found"));

        task.setTitle(taskDetails.getTitle());
        task.setDescription(taskDetails.getDescription());
        task.setStatus(taskDetails.getStatus());
        task.setAssignedUserId(taskDetails.getAssignedUserId());

        Task updatedTask = taskRepository.save(task);

        // Send event to Kafka
        TaskEvent event = new TaskEvent(
                "TASK_UPDATED",
                updatedTask.getId(),
                updatedTask.getTitle(),
                updatedTask.getDescription(),
                updatedTask.getAssignedUserId(),
                updatedTask.getStatus(),
                LocalDateTime.now()
        );
        eventProducer.sendTaskEvent(event);

        return updatedTask;
    }
}
