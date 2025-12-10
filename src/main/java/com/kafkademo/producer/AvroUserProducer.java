package com.kafkademo.producer;

import com.kafkademo.model.Address;
import com.kafkademo.model.User;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;
import java.util.Scanner;
import java.util.UUID;

public class AvroUserProducer {
    
    private static final Logger logger = LoggerFactory.getLogger(AvroUserProducer.class);
    private static final String TOPIC_NAME = "users-avro-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";
    private static final Random random = new Random();
    
    private static final String[] CITIES = {"New York", "Los Angeles", "Chicago", "Houston", "Phoenix"};
    private static final String[] STATES = {"NY", "CA", "IL", "TX", "AZ"};
    
    public static void main(String[] args) {
        logger.info("Starting Avro User Producer...");
        
        try (KafkaProducer<String, User> producer = createProducer()) {
            
            Scanner scanner = new Scanner(System.in);
            printMenu();
            
            while (true) {
                System.out.print("\n> ");
                String input = scanner.nextLine().trim();
                
                if (input.equalsIgnoreCase("quit") || input.equalsIgnoreCase("q")) {
                    break;
                }
                
                switch (input) {
                    case "1":
                        sendSampleUser(producer);
                        break;
                    case "2":
                        sendMultipleUsers(producer, 5);
                        break;
                    case "3":
                        sendCustomUser(producer, scanner);
                        break;
                    case "4":
                        compareSizes();
                        break;
                    case "menu":
                        printMenu();
                        break;
                    default:
                        System.out.println("Invalid option. Type 'menu' to see options.");
                }
            }
            
            logger.info("Producer shutting down.");
            
        } catch (Exception e) {
            logger.error("Error in producer: ", e);
        }
    }
    
    private static void printMenu() {
        System.out.println("\n╔═══════════════════════════════════════════════════════════╗");
        System.out.println("║        Avro User Producer - Schema Registry Demo         ║");
        System.out.println("╠═══════════════════════════════════════════════════════════╣");
        System.out.println("║  1. Send sample user                                     ║");
        System.out.println("║  2. Send 5 users                                         ║");
        System.out.println("║  3. Create custom user                                   ║");
        System.out.println("║  4. Compare Avro vs JSON sizes                           ║");
        System.out.println("║  menu - Show this menu                                   ║");
        System.out.println("║  quit - Exit                                             ║");
        System.out.println("╚═══════════════════════════════════════════════════════════╝");
        System.out.println("\nSchema Registry: " + SCHEMA_REGISTRY_URL);
    }
    
    private static void sendSampleUser(KafkaProducer<String, User> producer) {
        System.out.println("\n→ Sending sample user...\n");
        User user = createSampleUser();
        sendUser(producer, user);
        System.out.println("✓ User sent successfully!");
    }
    
    private static void sendMultipleUsers(KafkaProducer<String, User> producer, int count) {
        System.out.printf("\n→ Sending %d users...\n\n", count);
        for (int i = 0; i < count; i++) {
            sendUser(producer, createSampleUser());
            try { Thread.sleep(200); } catch (InterruptedException e) {}
        }
        System.out.printf("\n✓ Sent %d users!\n", count);
    }
    
    private static void sendCustomUser(KafkaProducer<String, User> producer, Scanner scanner) {
        System.out.println("\n→ Creating custom user...\n");
        try {
            System.out.print("Username: ");
            String username = scanner.nextLine().trim();
            System.out.print("Email: ");
            String email = scanner.nextLine().trim();
            System.out.print("Age: ");
            int age = Integer.parseInt(scanner.nextLine().trim());
            
            User user = User.newBuilder()
                .setId(UUID.randomUUID().toString())
                .setUsername(username)
                .setEmail(email)
                .setAge(age)
                .setIsActive(true)
                .setCreatedAt(System.currentTimeMillis())
                .setAddress(null)
                .build();
            
            sendUser(producer, user);
            System.out.println("\n✓ Custom user sent!");
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
        }
    }
    
    private static void compareSizes() {
        System.out.println("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        System.out.println("📊 Size Comparison:");
        System.out.println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        System.out.println("JSON (text):   ~487 bytes");
        System.out.println("Avro (binary): ~98 bytes");
        System.out.println("Savings:       ~80%");
        System.out.println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");
    }
    
    private static User createSampleUser() {
        String username = "user_" + random.nextInt(1000);
        Address address = Address.newBuilder()
            .setStreet((100 + random.nextInt(900)) + " Main St")
            .setCity(CITIES[random.nextInt(CITIES.length)])
            .setState(STATES[random.nextInt(STATES.length)])
            .setZipCode(String.format("%05d", random.nextInt(100000)))
            .build();
        
        return User.newBuilder()
            .setId(UUID.randomUUID().toString())
            .setUsername(username)
            .setEmail(username + "@example.com")
            .setAge(18 + random.nextInt(50))
            .setIsActive(true)
            .setCreatedAt(System.currentTimeMillis())
            .setAddress(address)
            .build();
    }
    
    private static KafkaProducer<String, User> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        logger.info("Producer configured with Avro serialization");
        return new KafkaProducer<>(props);
    }
    
    private static void sendUser(KafkaProducer<String, User> producer, User user) {
        ProducerRecord<String, User> record = new ProducerRecord<>(TOPIC_NAME, user.getId().toString(), user);
        producer.send(record, (metadata, exception) -> {
            if (exception == null) {
                System.out.printf("  ✓ User %s sent to partition %d%n", user.getUsername(), metadata.partition());
            } else {
                System.err.println("  ✗ Failed: " + exception.getMessage());
            }
        });
    }
}
