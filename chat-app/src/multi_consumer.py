from kafka import KafkaConsumer
import json
import threading
import time

def create_consumer(group_id, consumer_name):
    """Create consumer for specific group"""
    consumer = KafkaConsumer(
        'chat-messages',
        bootstrap_servers=['localhost:9092'],
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='latest'
    )
    
    print(f"🎧 {consumer_name} started (Group: {group_id})")
    
    try:
        for message in consumer:
            data = message.value
            print(f"📨 {consumer_name}: {data['from']} → {data['to']}: {data['message']} (Partition: {message.partition})")
    except Exception as e:
        print(f"❌ {consumer_name} error: {e}")
    finally:
        consumer.close()

if __name__ == "__main__":
    # Start multiple consumers in different groups
    consumers = [
        ('chat-servers', 'ChatServer1'),
        ('chat-servers', 'ChatServer2'),
        ('chat-servers', 'ChatServer3'),
        ('notifications', 'NotificationService'),
        ('analytics', 'AnalyticsService'),
        ('user-alice', 'AliceApp'),
        ('user-bob', 'BobApp')
    ]
    
    threads = []
    
    for group_id, consumer_name in consumers:
        thread = threading.Thread(
            target=create_consumer,
            args=(group_id, consumer_name)
        )
        thread.daemon = True
        thread.start()
        threads.append(thread)
        time.sleep(1)  # Stagger startup
    
    try:
        # Keep main thread alive
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n🛑 Stopping all consumers...")
