package com.example.smallservertest.controller;

import com.example.smallservertest.model.OrderMessage;
import com.example.smallservertest.model.Result;
import com.example.smallservertest.model.UserMessage;
import com.example.smallservertest.service.MessageService;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Demo REST API
 * 提供各种发送消息的接口供测试
 */
@RestController
@RequestMapping("/kafka")
public class KafkaController {

    private final MessageService messageService;

    public KafkaController(MessageService messageService) {
        this.messageService = messageService;
    }

    /**
     * 发送简单字符串消息
     * GET /kafka/simple?message=hello
     */
    @GetMapping("/simple")
    public Result<String> sendSimple(@RequestParam String message) {
        messageService.sendSimpleMessage(message);
        return Result.success("Simple message sent", message);
    }

    /**
     * 发送带 Key 的字符串消息
     * GET /kafka/simple/key?key=order-1&message=hello
     */
    @GetMapping("/simple/key")
    public Result<Map<String, String>> sendSimpleWithKey(
            @RequestParam String key,
            @RequestParam String message) {
        messageService.sendSimpleMessageWithKey(key, message);
        Map<String, String> data = new HashMap<>();
        data.put("key", key);
        data.put("message", message);
        return Result.success("Message sent with key", data);
    }

    /**
     * 发送订单消息
     * POST /kafka/order
     * Body: {"productId":"p-001","userId":"u-001","quantity":2,"amount":99.9}
     */
    @PostMapping("/order")
    public Result<OrderMessage> sendOrder(@RequestBody OrderMessage order) {
        if (order.getOrderId() == null) {
            order.setOrderId(java.util.UUID.randomUUID().toString());
        }
        messageService.sendOrderMessage(order);
        return Result.success("Order message sent", order);
    }

    /**
     * 同步发送订单（阻塞等待确认）
     * POST /kafka/order/sync
     */
    @PostMapping("/order/sync")
    public Result<OrderMessage> sendOrderSync(@RequestBody OrderMessage order) {
        if (order.getOrderId() == null) {
            order.setOrderId(java.util.UUID.randomUUID().toString());
        }
        messageService.sendOrderSync(order);
        return Result.success("Order sent synchronously", order);
    }

    /**
     * 发送订单到指定分区
     * POST /kafka/order/partition/{partition}
     */
    @PostMapping("/order/partition/{partition}")
    public Result<OrderMessage> sendOrderToPartition(
            @PathVariable int partition,
            @RequestBody OrderMessage order) {
        if (order.getOrderId() == null) {
            order.setOrderId(java.util.UUID.randomUUID().toString());
        }
        messageService.sendOrderToPartition(partition, order);
        return Result.success("Order sent to partition " + partition, order);
    }

    /**
     * 发送用户消息
     * POST /kafka/user
     * Body: {"userId":"u-001","username":"test","email":"test@example.com","action":"REGISTER"}
     */
    @PostMapping("/user")
    public Result<UserMessage> sendUser(@RequestBody UserMessage user) {
        messageService.sendUserMessage(user);
        return Result.success("User message sent", user);
    }

    /**
     * 批量发送订单消息
     * GET /kafka/order/batch?count=10
     */
    @GetMapping("/order/batch")
    public Result<Integer> sendBatchOrders(@RequestParam(defaultValue = "10") int count) {
        messageService.sendBatchOrders(count);
        return Result.success("Batch orders sent", count);
    }

    /**
     * 发送示例订单
     * GET /kafka/order/sample?amount=150
     */
    @GetMapping("/order/sample")
    public Result<OrderMessage> sendSampleOrder(@RequestParam(defaultValue = "100") Double amount) {
        OrderMessage order = messageService.createSampleOrder("sample-product", amount);
        messageService.sendOrderMessage(order);
        return Result.success("Sample order sent", order);
    }

    /**
     * 发送示例用户消息
     * GET /kafka/user/sample?action=REGISTER
     */
    @GetMapping("/user/sample")
    public Result<UserMessage> sendSampleUser(
            @RequestParam(defaultValue = "REGISTER") UserMessage.ActionType action) {
        UserMessage user = messageService.createSampleUser(action);
        messageService.sendUserMessage(user);
        return Result.success("Sample user sent", user);
    }
}