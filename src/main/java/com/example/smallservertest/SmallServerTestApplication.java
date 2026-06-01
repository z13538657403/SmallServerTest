package com.example.smallservertest;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class SmallServerTestApplication {

    public static void main(String[] args) {
        SpringApplication.run(SmallServerTestApplication.class, args);
    }
}