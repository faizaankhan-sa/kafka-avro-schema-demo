# Quick Start - Avro Schema Demo

## 🚀 Start in 5 Minutes

### Step 1: Start Infrastructure
```bash
docker-compose up -d
```

**Wait 30 seconds** for all services to start.

---

### Step 2: Verify Schema Registry
```bash
curl http://localhost:8081/subjects
# Should return: []
```

---

### Step 3: Build (Generates Java Classes!)
```bash
mvn clean compile
```

**What happens:**
- Maven reads `src/main/avro/user.avsc`
- Generates `User.java` and `Address.java`
- Compiles everything

**Check generated files:**
```bash
ls src/main/java/com/kafkademo/model/
# Should show: User.java, Address.java
```

---

### Step 4: Run Consumer (Terminal 1)
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.consumer.AvroUserConsumer"
```

---

### Step 5: Run Producer (Terminal 2)
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.producer.AvroUserProducer"
```

---

## 🎯 Quick Tests

### Test 1: Send Sample User
```
> 1
```

**Producer shows:**
```
✓ User user_123 sent to partition 0
```

**Consumer shows:**
```
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
👤 User #1 Received
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ID:       abc-123
Username: user_123
Email:    user_123@example.com
Age:      35
Active:   true

Address:
  456 Main St
  New York, NY 10001
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
```

---

### Test 2: Multiple Users
```
> 2
```

Sends 5 users rapidly!

---

### Test 3: Compare Sizes
```
> 4

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
📊 Size Comparison:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
JSON (text):   ~487 bytes
Avro (binary): ~98 bytes
Savings:       ~80%
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
```

**80% smaller!** 🎉

---

### Test 4: Custom User
```
> 3
Username: john
Email: john@example.com
Age: 30
```

---

## 🔍 Inspect Schema Registry

### Via API:
```bash
# List all schemas
curl http://localhost:8081/subjects

# Get schema details
curl http://localhost:8081/subjects/users-avro-topic-value/versions/latest
```

### Via Kafka UI:
1. Open: http://localhost:8080
2. Click "Schema Registry" (left sidebar)
3. See `users-avro-topic-value`
4. Click to see schema details

---

## 📊 What You're Seeing

### **Binary Format:**
```
Kafka UI → Topics → users-avro-topic → Messages

You'll see:
Value: [binary data]

Can't read it directly because it's binary!
But it's MUCH smaller!
```

### **Schema Validation:**
Every message is validated against the schema before sending!

Try to send invalid data:
```java
// This would fail at compile time:
User user = User.newBuilder()
    .setAge("thirty")  // ❌ Wrong type! Expects int
    .build();
```

---

## 🎓 Key Differences from Demo 03

| Feature | Demo 03 (JSON) | Demo 05 (Avro) |
|---------|---------------|----------------|
| **Format** | Text | Binary |
| **Size** | ~500 bytes | ~100 bytes |
| **Schema** | No | Yes (validated!) |
| **Generated** | Manual POJOs | Auto-generated |
| **Type Safe** | Runtime | Compile-time |

---

## 🛑 Stop Everything
```bash
# Stop apps (Ctrl+C)
docker-compose down
```

---

## 📖 Full Details
See **README.md** for complete explanations!

---

**This is production Kafka!** Most companies (LinkedIn, Netflix, Uber) use Avro! 🚀
