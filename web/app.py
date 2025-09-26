from flask import Flask, render_template, request, jsonify
from flask_socketio import SocketIO, emit, join_room, leave_room
from confluent_kafka import Producer, Consumer, KafkaException
import json
import threading
import time
import uuid
from datetime import datetime

app = Flask(__name__)
app.config['SECRET_KEY'] = 'TestingSecretKey12345'
socketio = SocketIO(app, cors_allowed_origins="*")

# In-memory storage (in production, use database)
users = {}  # {user_id: {name, socket_id, groups}}
groups = {}  # {group_id: {name, members, admin, created_at}}
group_messages = {}  # {group_id: [messages]}

# Kafka setup
producer = None
consumer = None
consumer_thread = None

def init_kafka():
    """Initialize Kafka producer and consumer"""
    global producer, consumer, consumer_thread
    
    try:
        # Confluent Kafka producer
        producer = Producer({
            'bootstrap.servers': 'localhost:9092',
            'client.id': 'chat-web-producer'
        })
        
        # Confluent Kafka consumer  
        consumer = Consumer({
            'bootstrap.servers': 'localhost:9092',
            'group.id': 'chat-web-app',
            'auto.offset.reset': 'latest'
        })
        consumer.subscribe(['group-messages'])
        
        # Start consumer thread
        consumer_thread = threading.Thread(target=consume_messages, daemon=True)
        consumer_thread.start()
        
        print("✅ Kafka initialized successfully")
    except Exception as e:
        print(f"❌ Kafka initialization failed: {e}")

def consume_messages():
    """Consume messages from Kafka and emit to WebSocket"""
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
                
            # Process message
            data = json.loads(msg.value().decode('utf-8'))
            group_id = data['group_id']
            
            # Store message in memory
            if group_id not in group_messages:
                group_messages[group_id] = []
            group_messages[group_id].append(data)
            
            # Emit to all users in the group
            socketio.emit('new_message', data, room=group_id)
            
    except Exception as e:
        print(f"❌ Consumer error: {e}")

@app.route('/')
def index():
    """Home page"""
    return render_template('index.html')

@app.route('/chat')
def chat():
    """Chat page"""
    return render_template('chat.html')

@socketio.on('connect')
def on_connect():
    """Handle user connection"""
    print(f"User connected: {request.sid}")

@socketio.on('disconnect')
def on_disconnect():
    """Handle user disconnection"""
    user_id = None
    for uid, user_data in users.items():
        if user_data.get('socket_id') == request.sid:
            user_id = uid
            break
    
    if user_id:
        del users[user_id]
        emit('user_left', {'user_id': user_id}, broadcast=True)
    
    print(f"User disconnected: {request.sid}")

@socketio.on('register_user')
def on_register_user(data):
    """Register new user"""
    user_name = data['name']
    user_id = str(uuid.uuid4())
    
    users[user_id] = {
        'name': user_name,
        'socket_id': request.sid,
        'groups': [],
        'connected_at': datetime.now().isoformat()
    }
    
    emit('user_registered', {
        'user_id': user_id,
        'name': user_name,
        'groups': list(groups.keys())
    })
    
    print(f"User registered: {user_name} ({user_id})")

@socketio.on('create_group')
def on_create_group(data):
    """Create new group"""
    user_id = data['user_id']
    group_name = data['group_name']
    group_id = str(uuid.uuid4())
    
    if user_id not in users:
        emit('error', {'message': 'User not found'})
        return
    
    groups[group_id] = {
        'name': group_name,
        'admin': user_id,
        'members': [user_id],
        'created_at': datetime.now().isoformat()
    }
    
    users[user_id]['groups'].append(group_id)
    group_messages[group_id] = []
    
    join_room(group_id)
    
    emit('group_created', {
        'group_id': group_id,
        'group_name': group_name,
        'admin': users[user_id]['name']
    })
    
    print(f"Group created: {group_name} by {users[user_id]['name']}")

@socketio.on('join_group')
def on_join_group(data):
    """Join existing group"""
    user_id = data['user_id']
    group_id = data['group_id']
    
    if user_id not in users or group_id not in groups:
        emit('error', {'message': 'User or group not found'})
        return
    
    if user_id not in groups[group_id]['members']:
        groups[group_id]['members'].append(user_id)
        users[user_id]['groups'].append(group_id)
    
    join_room(group_id)
    
    # Send recent messages
    recent_messages = group_messages.get(group_id, [])[-50:]  # Last 50 messages
    
    emit('joined_group', {
        'group_id': group_id,
        'group_name': groups[group_id]['name'],
        'members': [users[uid]['name'] for uid in groups[group_id]['members'] if uid in users],
        'messages': recent_messages
    })
    
    # Notify others in group
    emit('user_joined_group', {
        'group_id': group_id,
        'user_name': users[user_id]['name']
    }, room=group_id, include_self=False)
    
    print(f"User {users[user_id]['name']} joined group {groups[group_id]['name']}")

@socketio.on('send_message')
def on_send_message(data):
    """Send message to group"""
    user_id = data['user_id']
    group_id = data['group_id']
    message_text = data['message']
    
    if user_id not in users or group_id not in groups:
        emit('error', {'message': 'User or group not found'})
        return
    
    if user_id not in groups[group_id]['members']:
        emit('error', {'message': 'You are not a member of this group'})
        return
    
    message = {
        'message_id': str(uuid.uuid4()),
        'group_id': group_id,
        'user_id': user_id,
        'user_name': users[user_id]['name'],
        'message': message_text,
        'timestamp': time.time(),
        'formatted_time': datetime.now().strftime('%H:%M:%S')
    }
    
    # Send to Kafka (Confluent style)
    try:
        if producer:
            producer.produce(
                topic='group-messages',
                key=group_id.encode('utf-8'),
                value=json.dumps(message).encode('utf-8')
            )
            producer.flush()
        else:
            # Fallback to direct WebSocket
            if group_id not in group_messages:
                group_messages[group_id] = []
            group_messages[group_id].append(message)
            emit('new_message', message, room=group_id)
    
    except Exception as e:
        print(f"❌ Failed to send to Kafka: {e}")
        # Fallback to direct WebSocket
        if group_id not in group_messages:
            group_messages[group_id] = []
        group_messages[group_id].append(message)
        emit('new_message', message, room=group_id)

@socketio.on('get_groups')
def on_get_groups():
    """Get list of all groups"""
    group_list = []
    for group_id, group_data in groups.items():
        group_list.append({
            'group_id': group_id,
            'name': group_data['name'],
            'member_count': len(group_data['members']),
            'admin': users.get(group_data['admin'], {}).get('name', 'Unknown')
        })
    
    emit('groups_list', {'groups': group_list})

@socketio.on('leave_group')
def on_leave_group(data):
    """Leave a group"""
    user_id = data['user_id']
    group_id = data['group_id']
    
    if user_id in users and group_id in groups:
        if user_id in groups[group_id]['members']:
            groups[group_id]['members'].remove(user_id)
            users[user_id]['groups'].remove(group_id)
            
            leave_room(group_id)
            
            emit('left_group', {'group_id': group_id})
            emit('user_left_group', {
                'group_id': group_id,
                'user_name': users[user_id]['name']
            }, room=group_id)

if __name__ == '__main__':
    init_kafka()
    socketio.run(app, host='0.0.0.0', port=5000, debug=True)
