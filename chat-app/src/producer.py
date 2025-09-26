from kafka import KafkaProducer
import json
import time
import random

class ChatProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
    
    def send_message(self, user_from, user_to, message):
        """Send chat message"""
        chat_message = {
            'from': user_from,
            'to': user_to,
            'message': message,
            'timestamp': time.time()
        }
        
        # Use sender ID as key (same user = same partition)
        key = f"user_{user_from}"
        
        # Send to topic
        future = self.producer.send('chat-messages', key=key, value=chat_message)
        result = future.get(timeout=10)
        
        print(f"✅ Message sent: {user_from} → {user_to}: {message}")
        print(f"   Partition: {result.partition}, Offset: {result.offset}")
    
    def close(self):
        self.producer.close()

if __name__ == "__main__":
    producer = ChatProducer()
    
    # Simulate different users sending messages
    users = ['alice', 'bob', 'charlie', 'diana']
    messages = ['Hello!', 'How are you?', 'Good morning', 'See you later']
    
    try:
        for i in range(10):
            from_user = random.choice(users)
            to_user = random.choice([u for u in users if u != from_user])
            message = random.choice(messages)
            
            producer.send_message(from_user, to_user, message)
            time.sleep(2)
    
    except KeyboardInterrupt:
        print("\n🛑 Stopping producer...")
    finally:
        producer.close()
