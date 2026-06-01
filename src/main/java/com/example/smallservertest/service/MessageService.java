package com.example.smallservertest.service;

import com.example.smallservertest.config.KafkaProducerService;
import com.example.smallservertest.model.OrderMessage;
import com.example.smallservertest.model.UserMessage;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * 消息发送服务
 * 封装各种业务场景的消息发送
 */
@Service
public class MessageService {

    private final KafkaProducerService producerService;

    public MessageService(KafkaProducerService producerService) {
        this.producerService = producerService;
    }

    /**
     * 发送简单字符串消息
     */
    public void sendSimpleMessage(String message) {
        producerService.sendAsync("simple-topic", null, message);
    }

    /**
     * 发送带 Key 的消息
     * Key 用于决定消息发送到哪个分区（Hash）
     */
    public void sendSimpleMessageWithKey(String key, String message) {
        producerService.sendAsync("simple-topic", key, message);
    }

    /**
     * 发送订单消息
     */
    public void sendOrderMessage(OrderMessage order) {
        // 使用 orderId 作为 key，保证同一订单的消息有序
        producerService.sendAsync("order-topic", order.getOrderId(), order);
    }

    /**
     * 发送订单消息到指定分区
     */
    public void sendOrderToPartition(int partition, OrderMessage order) {
        producerService.sendToPartition("order-topic", partition, order.getOrderId(), order);
    }

    /**
     * 同步发送订单（确保消息送达）
     */
    public void sendOrderSync(OrderMessage order) {
        producerService.sendSync("order-topic", order.getOrderId(), order);
    }

    /**
     * 发送用户消息
     */
    public void sendUserMessage(UserMessage user) {
        // 使用 userId 作为 key
        producerService.sendAsync("user-topic", user.getUserId(), user);
    }

    /**
     * 创建示例订单
     */
    public OrderMessage createSampleOrder(String productId, Double amount) {
        return new OrderMessage(
                UUID.randomUUID().toString(),
                productId,
                "user-" + (int) (Math.random() * 1000),
                (int) (Math.random() * 10) + 1,
                amount
        );
    }

    /**
     * 创建示例用户
     */
    public UserMessage createSampleUser(UserMessage.ActionType action) {
        String userId = UUID.randomUUID().toString().substring(0, 8);
        return new UserMessage(
                userId,
                "user_" + userId,
                userId + "@example.com",
                action
        );
    }

    /**
     * 批量发送订单
     */
    public void sendBatchOrders(int count) {
        for (int i = 0; i < count; i++) {
            OrderMessage order = createSampleOrder(
                    "product-" + (i % 10),
                    50.0 + Math.random() * 200
            );
            sendOrderMessage(order);
        }
    }
}