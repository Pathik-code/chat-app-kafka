# Chat Application with Kafka 💬

A real-time chat application built with Python and Apache Kafka.

## 📁 Project Structure

```
chat-app/
├── src/
│   ├── producer.py          # Kafka message producer
│   ├── consumer.py          # Single Kafka consumer
│   └── multi_consumer.py    # Multiple consumers demo
├── config/
│   └── settings.py          # Application configuration
├── scripts/
│   ├── create_topics.sh     # Create Kafka topics
│   └── health_check.sh      # Check Kafka status
├── requirements.txt         # Python dependencies
└── README.md               # This file
```

## 🚀 Quick Start

### 1. Start Kafka
```bash
# From kafka-docker directory
docker-compose up -d
```

### 2. Install Python Dependencies
```bash
pip install -r requirements.txt
```

### 3. Create Topics
```bash
chmod +x scripts/create_topics.sh
./scripts/create_topics.sh
```

### 4. Run Consumers
```bash
# Terminal 1: Start chat server consumer
python src/consumer.py chat-servers server1

# Terminal 2: Start notification consumer  
python src/consumer.py notifications notify-service

# Terminal 3: Start multi-consumer demo
python src/multi_consumer.py
```

### 5. Send Messages
```bash
# Terminal 4: Run producer
python src/producer.py
```

## 📊 How It Works

### Topics & Partitions
- **chat-messages**: 3 partitions for chat messages
- **user-events**: 3 partitions for user activities
- **notifications**: 2 partitions for notifications

### Consumer Groups
- **chat-servers**: Handle real-time message delivery
- **notifications**: Send push notifications
- **analytics**: Process message analytics

### Message Flow
1. Producer sends message with user key
2. Kafka routes to partition based on key
3. Multiple consumer groups process same message
4. Each group handles different business logic

## 🔧 Commands

```bash
# Check Kafka health
./scripts/health_check.sh

# List topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Monitor messages
docker exec kafka kafka-console-consumer \
  --topic chat-messages \
  --bootstrap-server localhost:9092 \
  --from-beginning
```

## 🎯 Key Concepts Demonstrated

1. **Key-based Partitioning**: Messages from same user go to same partition
2. **Consumer Groups**: Multiple services process same messages independently  
3. **Horizontal Scaling**: Add more consumers to handle load
4. **Message Ordering**: Messages ordered within each partition
5. **Fault Tolerance**: Consumers can restart and continue processing
