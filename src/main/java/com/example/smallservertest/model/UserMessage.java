package com.example.smallservertest.model;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 用户消息实体类
 */
public class UserMessage implements Serializable {

    private String userId;
    private String username;
    private String email;
    private ActionType action;
    private LocalDateTime timestamp;

    public UserMessage() {
        this.timestamp = LocalDateTime.now();
    }

    public UserMessage(String userId, String username, String email, ActionType action) {
        this.userId = userId;
        this.username = username;
        this.email = email;
        this.action = action;
        this.timestamp = LocalDateTime.now();
    }

    public enum ActionType {
        REGISTER, LOGIN, LOGOUT, UPDATE, DELETE
    }

    // Getters and Setters
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
    public ActionType getAction() { return action; }
    public void setAction(ActionType action) { this.action = action; }
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }

    @Override
    public String toString() {
        return "UserMessage{" +
                "userId='" + userId + '\'' +
                ", username='" + username + '\'' +
                ", email='" + email + '\'' +
                ", action=" + action +
                ", timestamp=" + timestamp +
                '}';
    }
}
