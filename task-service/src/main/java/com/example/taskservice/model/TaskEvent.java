package com.example.taskservice.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class TaskEvent {
    private String eventType; // TASK_CREATED, TASK_ASSIGNED, TASK_UPDATED, TASK_COMPLETED
    private Long taskId;
    private String title;
    private String description;
    private Long assignedUserId;
    private String status;
    private LocalDateTime timestamp;
}