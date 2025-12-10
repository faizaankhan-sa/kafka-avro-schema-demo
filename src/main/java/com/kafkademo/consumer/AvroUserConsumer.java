package com.kafkademo.consumer;

import com.kafkademo.model.User;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class AvroUserConsumer {
    
    private static final Logger logger = LoggerFactory.getLogger(AvroUserConsumer.class);
    private static final String TOPIC_NAME = "users-avro-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";
    private static final String GROUP_ID = "avro-user-group";
    
    private static volatile boolean running = true;
    private static int totalUsers = 0;
    
    public static void main(String[] args) {
        logger.info("Starting Avro User Consumer...");
        
        Runtime.getRuntime().addShutdownHook(new Thread(() -> running = false));
        
        try (KafkaConsumer<String, User> consumer = createConsumer()) {
            consumer.subscribe(Collections.singletonList(TOPIC_NAME));
            
            System.out.println("\n╔═══════════════════════════════════════════════════════════╗");
            System.out.println("║        Avro User Consumer - Schema Registry Demo         ║");
            System.out.println("╚═══════════════════════════════════════════════════════════╝");
            System.out.println("\n🔄 Waiting for users...\n");
            
            while (running) {
                ConsumerRecords<String, User> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, User> record : records) {
                    processUser(record);
                }
                
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
            
            logger.info("Consumer shutting down. Total users: {}", totalUsers);
            
        } catch (Exception e) {
            logger.error("Error in consumer: ", e);
        }
    }
    
    private static void processUser(ConsumerRecord<String, User> record) {
        User user = record.value();
        totalUsers++;
        
        System.out.println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        System.out.printf("👤 User #%d Received%n", totalUsers);
        System.out.println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        System.out.printf("ID:       %s%n", user.getId());
        System.out.printf("Username: %s%n", user.getUsername());
        System.out.printf("Email:    %s%n", user.getEmail());
        System.out.printf("Age:      %d%n", user.getAge());
        System.out.printf("Active:   %s%n", user.getIsActive());
        
        if (user.getAddress() != null) {
            System.out.println("\nAddress:");
            System.out.printf("  %s%n", user.getAddress().getStreet());
            System.out.printf("  %s, %s %s%n", 
                user.getAddress().getCity(), 
                user.getAddress().getState(), 
                user.getAddress().getZipCode());
        }
        
        System.out.println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");
    }
    
    private static KafkaConsumer<String, User> createConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
        props.put("specific.avro.reader", "true");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        
        logger.info("Consumer configured with Avro deserialization");
        return new KafkaConsumer<>(props);
    }
}
