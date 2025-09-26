from kafka import KafkaConsumer
import json
import threading

class ChatConsumer:
    def __init__(self, group_id, user_id=None):
        self.group_id = group_id
        self.user_id = user_id
        
        self.consumer = KafkaConsumer(
            'chat-messages',
            bootstrap_servers=['localhost:9092'],
            group_id=group_id,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            auto_offset_reset='earliest'  # Read from beginning
        )
    
    def start_consuming(self):
        """Start consuming messages"""
        print(f"🎧 Consumer [{self.group_id}] listening for messages...")
        
        try:
            for message in self.consumer:
                self.process_message(message)
        except KeyboardInterrupt:
            print(f"\n🛑 Stopping consumer [{self.group_id}]")
        finally:
            self.consumer.close()
    
    def process_message(self, message):
        """Process received message"""
        data = message.value
        key = message.key
        
        print(f"📨 [{self.group_id}] Received message:")
        print(f"   Key: {key}")
        print(f"   From: {data['from']} → To: {data['to']}")
        print(f"   Message: {data['message']}")
        print(f"   Partition: {message.partition}, Offset: {message.offset}")
        print(f"   Timestamp: {data['timestamp']}")
        print("-" * 50)

def start_consumer(group_id, user_id=None):
    """Helper function to start consumer in thread"""
    consumer = ChatConsumer(group_id, user_id)
    consumer.start_consuming()

if __name__ == "__main__":
    import sys
    
    if len(sys.argv) < 2:
        print("Usage: python consumer.py <group_id> [user_id]")
        sys.exit(1)
    
    group_id = sys.argv[1]
    user_id = sys.argv[2] if len(sys.argv) > 2 else None
    
    consumer = ChatConsumer(group_id, user_id)
    consumer.start_consuming()
