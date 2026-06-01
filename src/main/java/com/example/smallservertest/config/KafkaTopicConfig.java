package com.example.smallservertest.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka Topic 配置类
 * 演示如何通过代码创建和管理 Topic
 */
@Configuration
public class KafkaTopicConfig {

    /**
     * 订单主题 - 3个分区，1个副本
     */
    @Bean
    public NewTopic orderTopic() {
        return TopicBuilder.name("order-topic")
                .partitions(3)
                .replicas(1)
                .compact()
                .build();
    }

    /**
     * 用户主题 - 3个分区
     */
    @Bean
    public NewTopic userTopic() {
        return TopicBuilder.name("user-topic")
                .partitions(3)
                .replicas(1)
                .build();
    }

    /**
     * 简单字符串消息主题
     */
    @Bean
    public NewTopic simpleTopic() {
        return TopicBuilder.name("simple-topic")
                .partitions(1)
                .replicas(1)
                .build();
    }

    /**
     * 死信队列主题 - 用于存储消费失败的消息
     */
    @Bean
    public NewTopic dlqTopic() {
        return TopicBuilder.name("dlq-topic")
                .partitions(1)
                .replicas(1)
                .build();
    }
}
