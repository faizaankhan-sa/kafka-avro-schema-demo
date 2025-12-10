# Demo 05: Avro Schema & Schema Registry - Complete Guide

## 🎯 What This Demo Shows

### **Key Concepts:**
1. **Schema Registry** - Central schema storage and validation
2. **Avro Serialization** - Compact binary format (80% smaller than JSON!)
3. **Schema Evolution** - Backward/forward compatibility
4. **Type Safety** - Compile-time validation
5. **Performance** - Faster serialization/deserialization

---

## 📊 Avro vs JSON Comparison

| Feature | JSON (Demo 03) | Avro (Demo 05) |
|---------|----------------|----------------|
| **Format** | Text (`"name":"John"`) | Binary (`0x4A6F686E`) |
| **Size** | ~500 bytes | ~100 bytes |
| **Savings** | - | **80% smaller!** |
| **Schema** | No validation | ✅ Validated |
| **Evolution** | Manual | ✅ Automatic |
| **Speed** | Slower (parse text) | ⚡ Faster (binary) |
| **Human Readable** | Yes | No (need tools) |
| **Type Safety** | Runtime | ✅ Compile-time |

---

## 🏗️ Architecture

```
Producer                Schema Registry              Consumer
   |                           |                         |
Create User                Schema v1                 Fetch Schema
   ↓                           |                         ↓
Avro Serializer ──Register──→ Store Schema  ←──Get──Avro Deserializer
   ↓                           |                         ↓
Binary + SchemaID              |                    Deserialize
   ↓                           |                         ↓
Kafka Topic ──────────────────────────────────────────→
```

---

## 📦 What's Included

### **Infrastructure (docker-compose.yml):**
```yaml
services:
  zookeeper:      # Port 2181
  kafka:          # Port 9092
  schema-registry: # Port 8081 ← NEW!
  kafka-ui:       # Port 8080
```

### **The NEW Service - Schema Registry:**
- **Port:** 8081
- **Purpose:** Stores and validates schemas
- **API:** http://localhost:8081
- **UI Integration:** Kafka UI can see schemas

---

## 📋 Schema Definition (user.avsc)

```json
{
  "type": "record",
  "name": "User",
  "namespace": "com.kafkademo.model",
  "fields": [
    {
      "name": "id",
      "type": "string",
      "doc": "Unique user identifier"
    },
    {
      "name": "username",
      "type": "string"
    },
    {
      "name": "email",
      "type": "string"
    },
    {
      "name": "age",
      "type": "int"
    },
    {
      "name": "isActive",
      "type": "boolean",
      "default": true
    },
    {
      "name": "createdAt",
      "type": "long",
      "logicalType": "timestamp-millis"
    },
    {
      "name": "address",
      "type": ["null", {
        "type": "record",
        "name": "Address",
        "fields": [
          {"name": "street", "type": "string"},
          {"name": "city", "type": "string"},
          {"name": "state", "type": "string"},
          {"name": "zipCode", "type": "string"}
        ]
      }],
      "default": null
    }
  ]
}
```

---

## 🛠️ How Maven Generates Classes

### **Step 1: Define Schema (.avsc file)**
```
src/main/avro/user.avsc  ← You create this
```

### **Step 2: Run Maven**
```bash
mvn clean compile
```

### **Step 3: Maven Avro Plugin Runs**
```
Reading: user.avsc
Generating: User.java
Generating: Address.java
   ↓
src/main/java/com/kafkademo/model/
  ├── User.java      ← Generated!
  └── Address.java   ← Generated!
```

### **Step 4: Use Generated Classes**
```java
// You can now use these in your code!
User user = User.newBuilder()
    .setId("123")
    .setUsername("john")
    .setEmail("john@example.com")
    .setAge(30)
    .build();
```

---

## 🔍 What Happens Behind the Scenes

### **Sending a Message (Step-by-Step):**

#### **1. Create User Object (Java)**
```java
User user = User.newBuilder()
    .setUsername("john")
    .setEmail("john@example.com")
    .setAge(30)
    .build();
```

#### **2. Producer Sends**
```java
producer.send(new ProducerRecord<>("users-topic", user));
```

#### **3. Avro Serializer Runs**

**Check Schema Registry:**
```
GET http://localhost:8081/subjects/users-topic-value/versions/latest
```

**Response:**
```json
{
  "id": 1,
  "schema": "{\"type\":\"record\",\"name\":\"User\"...}"
}
```

**Schema ID = 1**

#### **4. Serialize to Binary**

**JSON equivalent (500 bytes):**
```json
{"id":"abc123","username":"john","email":"john@example.com","age":30,"isActive":true,"createdAt":1702345678000,"address":{"street":"123 Main St","city":"New York","state":"NY","zipCode":"10001"}}
```

**Avro binary (~100 bytes):**
```
[0x00]                    ← Magic byte
[0x00, 0x00, 0x00, 0x01] ← Schema ID (4 bytes)
[0x0C, 0x61, 0x62, ...]  ← Data (binary)
```

**Structure:**
```
Byte 0:      Magic byte (0x00)
Bytes 1-4:   Schema ID (0x00000001)
Bytes 5+:    Actual data in binary
```

#### **5. Send to Kafka**
```
Total message size: ~100 bytes
(vs 500 bytes for JSON!)
```

---

### **Receiving a Message:**

#### **1. Consumer Polls**
```java
ConsumerRecords<String, User> records = consumer.poll(Duration.ofSeconds(1));
```

#### **2. Avro Deserializer Runs**

**Read magic byte and schema ID:**
```
Byte 0:     0x00 (magic byte)
Bytes 1-4:  0x00000001 (schema ID = 1)
```

**Fetch schema from Registry:**
```
GET http://localhost:8081/schemas/ids/1
```

**Response:** Full User schema

#### **3. Deserialize Binary → Java Object**
```
Binary bytes → Schema → Java User object
```

#### **4. Consumer Receives User Object**
```java
for (ConsumerRecord<String, User> record : records) {
    User user = record.value();  // Already deserialized!
    System.out.println(user.getUsername());
}
```

---

## 🎓 Schema Evolution Examples

### **Version 1 (Initial Schema):**
```json
{
  "name": "User",
  "fields": [
    {"name": "id", "type": "string"},
    {"name": "username", "type": "string"},
    {"name": "email", "type": "string"}
  ]
}
```

### **Version 2 (Add Field - Backward Compatible):**
```json
{
  "name": "User",
  "fields": [
    {"name": "id", "type": "string"},
    {"name": "username", "type": "string"},
    {"name": "email", "type": "string"},
    {"name": "phone", "type": ["null", "string"], "default": null}
  ]
}
```

**What happens:**
- Old consumers: Ignore "phone" field (still work!)
- New consumers: Read "phone" field (or null)
- ✅ **Backward compatible!**

### **Version 3 (Remove Field - Forward Compatible):**
```json
{
  "name": "User",
  "fields": [
    {"name": "id", "type": "string"},
    {"name": "username", "type": "string"}
    // "email" removed
  ]
}
```

**What happens:**
- New producers: Don't send "email"
- Old consumers: See "email" as null/default
- ✅ **Forward compatible!**

---

## 🚀 Running the Demo

### **Step 1: Start Infrastructure**
```bash
cd demo-05-avro-schema
docker-compose up -d
```

**Wait 30 seconds**, then verify:
```bash
docker ps
# Should show: zookeeper, kafka, schema-registry, kafka-ui
```

### **Step 2: Verify Schema Registry**
```bash
curl http://localhost:8081/subjects
# Should return: [] (empty at first)
```

### **Step 3: Build Project**
```bash
mvn clean compile
```

**This generates Java classes from .avsc schema!**

Check generated files:
```bash
ls src/main/java/com/kafkademo/model/
# Should show: User.java, Address.java
```

### **Step 4: Run Consumer**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.consumer.AvroUserConsumer"
```

### **Step 5: Run Producer**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.producer.AvroUserProducer"
```

### **Step 6: Test!**

**In Producer:**
```
> 1  (Send sample user)
> 4  (Compare Avro vs JSON sizes)
```

---

## 🔍 Inspecting Schemas

### **Via API:**
```bash
# List all subjects (topics with schemas)
curl http://localhost:8081/subjects

# Get schema for topic
curl http://localhost:8081/subjects/users-avro-topic-value/versions/latest

# Get schema by ID
curl http://localhost:8081/schemas/ids/1
```

### **Via Kafka UI:**
1. Open: http://localhost:8080
2. Click "Schema Registry" (left sidebar)
3. See all registered schemas
4. Click schema to see details

---

## 📊 Size Comparison Demo

**Run option 4 in producer:**

```
> 4

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
📊 Size Comparison:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
JSON (text):   ~487 bytes
Avro (binary): ~98 bytes
Savings:       ~80%
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

💡 Avro uses compact binary format!
```

---

## 🎯 Key Takeaways

### **Why Use Avro + Schema Registry?**

1. **Smaller Messages**
   - 80% less network bandwidth
   - 80% less disk space
   - Faster transmission

2. **Schema Validation**
   - Catch errors at compile-time
   - No bad data in Kafka
   - Type safety

3. **Schema Evolution**
   - Add/remove fields safely
   - Backward/forward compatible
   - No breaking changes

4. **Performance**
   - Faster serialization (binary)
   - Faster deserialization
   - Less CPU usage

5. **Documentation**
   - Schema = documentation
   - Always up-to-date
   - Self-describing data

---

## 🆚 When to Use What?

### **Use JSON (Demo 03) When:**
- ✅ Debugging/development
- ✅ Human readability important
- ✅ Low message volume
- ✅ Simple data structures
- ✅ No schema evolution needed

### **Use Avro (Demo 05) When:**
- ✅ Production systems
- ✅ High message volume (millions/day)
- ✅ Network/disk constraints
- ✅ Schema will evolve over time
- ✅ Multiple teams/services
- ✅ Type safety required

---

## 📚 Real-World Use Cases

### **LinkedIn (Created Avro!)**
- Billions of messages/day
- Schema evolution across teams
- Saved 80% storage costs

### **Netflix**
- Event streaming at scale
- Schema validation
- Backward compatibility

### **Uber**
- Real-time analytics
- Compact messages
- Fast processing

---

## 🔧 Advanced Topics

### **Schema Compatibility Modes:**

**BACKWARD (default):**
- New schema can read old data
- Can add optional fields
- Can remove fields

**FORWARD:**
- Old schema can read new data
- Can remove fields
- Can add optional fields

**FULL:**
- Both backward and forward
- Most restrictive
- Safest

**NONE:**
- No compatibility checks
- Dangerous!

---

## 🛑 Cleanup

```bash
# Stop applications (Ctrl+C)

# Stop infrastructure
docker-compose down

# Remove all data
docker-compose down -v
```

---

## 🎓 Summary

### **What You Learned:**

✅ Avro serialization (binary format)  
✅ Schema Registry (central schema storage)  
✅ Schema evolution (add/remove fields safely)  
✅ Size optimization (80% smaller!)  
✅ Type safety (compile-time validation)  
✅ Performance benefits (faster processing)  

### **Progression:**

```
Demo 01: Strings
   ↓
Demo 03: JSON (text, ~500 bytes)
   ↓
Demo 05: Avro (binary, ~100 bytes)  ← 80% smaller!
```

---

**This is production-grade Kafka!** 🚀

Most large companies use Avro with Schema Registry for their Kafka pipelines!
