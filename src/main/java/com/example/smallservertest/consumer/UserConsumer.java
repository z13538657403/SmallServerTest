package com.example.smallservertest.consumer;

import com.example.smallservertest.model.UserMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 用户消息消费者
 * 演示消费统计和多消费者组
 */
@Component
public class UserConsumer {

    // 统计消费数量
    private final ConcurrentHashMap<String, AtomicInteger> consumerStats = new ConcurrentHashMap<>();

    /**
     * 消费者组1: 用户服务
     * 处理用户注册等事件
     */
    @KafkaListener(topics = "user-topic", groupId = "user-service-group")
    public void consumeForUserService(ConsumerRecord<String, UserMessage> record) {
        incrementStats("user-service-group");
        System.out.println("[UserService] Key: " + record.key() +
                ", User: " + record.value().getUsername() +
                ", Action: " + record.value().getAction());
    }

    /**
     * 消费者组2: 通知服务
     * 发送通知邮件等
     */
    @KafkaListener(topics = "user-topic", groupId = "notification-service-group")
    public void consumeForNotificationService(UserMessage message) {
        incrementStats("notification-service-group");
        System.out.println("[Notification] Sending notification to: " + message.getEmail() +
                " for action: " + message.getAction());
    }

    /**
     * 消费者组3: 审计服务
     * 记录用户操作日志
     */
    @KafkaListener(topics = "user-topic", groupId = "audit-service-group")
    public void consumeForAuditService(UserMessage message) {
        incrementStats("audit-service-group");
        System.out.println("[Audit] User " + message.getUserId() +
                " performed " + message.getAction() +
                " at " + message.getTimestamp());
    }

    private void incrementStats(String groupName) {
        consumerStats.computeIfAbsent(groupName, k -> new AtomicInteger(0)).incrementAndGet();
    }

    public int getConsumeCount(String groupName) {
        AtomicInteger count = consumerStats.get(groupName);
        return count == null ? 0 : count.get();
    }

    public void resetStats() {
        consumerStats.clear();
    }
}