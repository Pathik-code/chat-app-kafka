# Learning Kafka Through Hands-On Projects

I'll guide you through learning Kafka with practical projects, starting from basics and building up to complex systems like your E-commerce Price Intelligence.

## 🎯 Learning Path: Beginner to Advanced

### Phase 1: Kafka Fundamentals (Week 1-2)

#### Project 1: Simple Chat Application
**Goal**: Understand basic Producer-Consumer pattern

````python
from kafka import KafkaProducer
import json

class ChatProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    
    def send_message(self, username, message):
        data = {
            'username': username,
            'message': message,
            'timestamp': str(datetime.now())
        }
        self.producer.send('chat-messages', data)
        print(f"Sent: {username}: {message}")

# Usage
chat = ChatProducer()
while True:
    username = input("Username: ")
    message = input("Message: ")
    chat.send_message(username, message)
````

````python
from kafka import KafkaConsumer
import json

class ChatConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'chat-messages',
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest'  # Only new messages
        )
    
    def listen(self):
        print("Listening for messages...")
        for message in self.consumer:
            data = message.value
            print(f"[{data['timestamp']}] {data['username']}: {data['message']}")

# Usage
chat_listener = ChatConsumer()
chat_listener.listen()
````

**Learning Outcomes**:
- Basic Producer/Consumer concepts
- Topic creation and messaging
- JSON serialization/deserialization

---

#### Project 2: Web Analytics Tracker
**Goal**: Learn about partitions and consumer groups

````python
from kafka import KafkaProducer
import json
import random
import time

class WebEventProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        self.events = ['page_view', 'click', 'purchase', 'signup', 'logout']
        self.pages = ['/home', '/products', '/cart', '/checkout', '/profile']
    
    def generate_events(self):
        while True:
            event = {
                'user_id': f"user_{random.randint(1, 1000)}",
                'event_type': random.choice(self.events),
                'page': random.choice(self.pages),
                'timestamp': int(time.time()),
                'session_id': f"session_{random.randint(1, 100)}"
            }
            
            # Use user_id as key for partitioning
            self.producer.send(
                'web-events', 
                key=event['user_id'].encode('utf-8'),
                value=event
            )
            
            print(f"Event sent: {event}")
            time.sleep(1)

producer = WebEventProducer()
producer.generate_events()
````

````python
from kafka import KafkaConsumer
import json
from collections import defaultdict

class WebAnalyticsConsumer:
    def __init__(self, consumer_group, consumer_id):
        self.consumer = KafkaConsumer(
            'web-events',
            bootstrap_servers=['localhost:9092'],
            group_id=consumer_group,
            client_id=consumer_id,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        self.event_counts = defaultdict(int)
        self.page_views = defaultdict(int)
    
    def process_events(self):
        print(f"Consumer {self.consumer.config['client_id']} started...")
        
        for message in self.consumer:
            event = message.value
            partition = message.partition
            
            # Process the event
            self.event_counts[event['event_type']] += 1
            if event['event_type'] == 'page_view':
                self.page_views[event['page']] += 1
            
            print(f"[Partition {partition}] Processed: {event['event_type']} on {event['page']}")
            
            # Print analytics every 10 events
            total_events = sum(self.event_counts.values())
            if total_events % 10 == 0:
                print(f"\n--- Analytics Summary ---")
                print(f"Total events: {total_events}")
                print(f"Event types: {dict(self.event_counts)}")
                print(f"Popular pages: {dict(list(self.page_views.items())[:3])}")
                print("------------------------\n")

# Run multiple consumers (in separate terminals)
# Terminal 1: python analytics_consumer.py analytics-group consumer-1
# Terminal 2: python analytics_consumer.py analytics-group consumer-2

import sys
if len(sys.argv) == 3:
    group = sys.argv[1]
    consumer_id = sys.argv[2]
    
    consumer = WebAnalyticsConsumer(group, consumer_id)
    consumer.process_events()
````

**Setup Commands**:
````bash
# Create topic with 3 partitions
docker exec -it kafka kafka-topics --create --topic web-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# List consumer groups
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Check consumer group details
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group analytics-group
````

**Learning Outcomes**:
- Partitioning strategy (by user_id)
- Consumer groups for parallel processing
- Load balancing across consumers

---

### Phase 2: Intermediate Concepts (Week 3-4)

#### Project 3: Stock Price Monitor
**Goal**: Learn streaming, windowing, and real-time analytics

````python
import yfinance as yf
from kafka import KafkaProducer
import json
import time
import threading

class StockPriceProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        self.stocks = ['AAPL', 'GOOGL', 'MSFT', 'TSLA', 'AMZN']
    
    def fetch_and_send_prices(self, symbol):
        while True:
            try:
                # Fetch real stock price
                stock = yf.Ticker(symbol)
                data = stock.history(period='1d', interval='1m')
                
                if not data.empty:
                    latest = data.iloc[-1]
                    price_data = {
                        'symbol': symbol,
                        'price': float(latest['Close']),
                        'volume': int(latest['Volume']),
                        'timestamp': int(time.time()),
                        'change': float(latest['Close'] - latest['Open'])
                    }
                    
                    self.producer.send('stock-prices', price_data)
                    print(f"Sent {symbol}: ${price_data['price']:.2f}")
                
            except Exception as e:
                print(f"Error fetching {symbol}: {e}")
            
            time.sleep(30)  # Fetch every 30 seconds
    
    def start_all_stocks(self):
        threads = []
        for symbol in self.stocks:
            thread = threading.Thread(target=self.fetch_and_send_prices, args=(symbol,))
            thread.daemon = True
            thread.start()
            threads.append(thread)
        
        # Keep main thread alive
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("Stopping producer...")

producer = StockPriceProducer()
producer.start_all_stocks()
````

````python
from kafka import KafkaConsumer
import json
from collections import defaultdict, deque
import time

class StockPriceAnalyzer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'stock-prices',
            bootstrap_servers=['localhost:9092'],
            group_id='price-analyzer',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Store last 10 prices for each stock (sliding window)
        self.price_windows = defaultdict(lambda: deque(maxlen=10))
        self.alert_producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    
    def calculate_moving_average(self, prices):
        if len(prices) < 2:
            return None
        return sum(prices) / len(prices)
    
    def detect_price_spike(self, symbol, current_price, window):
        if len(window) < 5:  # Need at least 5 data points
            return False
        
        avg_price = self.calculate_moving_average(list(window)[:-1])  # Exclude current price
        threshold = avg_price * 0.05  # 5% threshold
        
        return abs(current_price - avg_price) > threshold
    
    def analyze_prices(self):
        print("Starting price analysis...")
        
        for message in self.consumer:
            stock_data = message.value
            symbol = stock_data['symbol']
            price = stock_data['price']
            
            # Add to sliding window
            self.price_windows[symbol].append(price)
            
            # Calculate analytics
            window = self.price_windows[symbol]
            if len(window) >= 2:
                prev_price = list(window)[-2]
                change_pct = ((price - prev_price) / prev_price) * 100
                
                moving_avg = self.calculate_moving_average(list(window))
                
                print(f"{symbol}: ${price:.2f} | Change: {change_pct:+.2f}% | MA: ${moving_avg:.2f}")
                
                # Detect significant price movements
                if self.detect_price_spike(symbol, price, window):
                    alert = {
                        'symbol': symbol,
                        'alert_type': 'price_spike',
                        'current_price': price,
                        'moving_average': moving_avg,
                        'deviation_pct': ((price - moving_avg) / moving_avg) * 100,
                        'timestamp': stock_data['timestamp']
                    }
                    
                    self.alert_producer.send('price-alerts', alert)
                    print(f"🚨 ALERT: {symbol} price spike detected!")

analyzer = StockPriceAnalyzer()
analyzer.analyze_prices()
````

````python
from kafka import KafkaConsumer
import json
import smtplib
from email.mime.text import MIMEText

class AlertHandler:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'price-alerts',
            bootstrap_servers=['localhost:9092'],
            group_id='alert-handlers',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
    
    def send_notification(self, alert):
        symbol = alert['symbol']
        deviation = alert['deviation_pct']
        price = alert['current_price']
        
        # For demo, just print. In real app, send email/SMS
        print(f"""
        🔔 STOCK ALERT 🔔
        Symbol: {symbol}
        Current Price: ${price:.2f}
        Deviation: {deviation:+.2f}%
        Time: {alert['timestamp']}
        """)
    
    def handle_alerts(self):
        print("Alert handler started...")
        
        for message in self.consumer:
            alert = message.value
            self.send_notification(alert)

handler = AlertHandler()
handler.handle_alerts()
````

**Learning Outcomes**:
- Real-time data processing
- Sliding window analytics
- Multi-topic communication
- Alert generation patterns

---

### Phase 3: Advanced Integration (Week 5-6)

#### Project 4: E-commerce Price Intelligence (Your Project!)

Now let's implement a simplified version of your e-commerce system:

````python
import requests
from bs4 import BeautifulSoup
from kafka import KafkaProducer
import json
import time
import random

class EcommerceScraper:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Demo products (you'd use real URLs)
        self.products = {
            'laptop-1': 'https://example.com/laptop-1',
            'phone-1': 'https://example.com/phone-1',
            'headphones-1': 'https://example.com/headphones-1'
        }
    
    def scrape_price(self, product_id, url):
        # Simulate price scraping (replace with real scraping)
        base_prices = {
            'laptop-1': 999,
            'phone-1': 699,
            'headphones-1': 199
        }
        
        # Add some random variation
        base_price = base_prices.get(product_id, 100)
        variation = random.uniform(-0.15, 0.15)  # ±15% variation
        current_price = base_price * (1 + variation)
        
        return {
            'product_id': product_id,
            'platform': 'demo-store',
            'price': round(current_price, 2),
            'currency': 'USD',
            'availability': random.choice(['in_stock', 'low_stock', 'out_of_stock']),
            'timestamp': int(time.time()),
            'url': url
        }
    
    def start_scraping(self):
        print("Starting price scraping...")
        
        while True:
            for product_id, url in self.products.items():
                try:
                    price_data = self.scrape_price(product_id, url)
                    
                    self.producer.send('product-prices', price_data)
                    print(f"Scraped {product_id}: ${price_data['price']} [{price_data['availability']}]")
                    
                except Exception as e:
                    print(f"Error scraping {product_id}: {e}")
                
                time.sleep(2)  # Delay between products
            
            time.sleep(30)  # Wait before next scraping cycle

scraper = EcommerceScraper()
scraper.start_scraping()
````

````python
from kafka import KafkaConsumer, KafkaProducer
import json
from collections import defaultdict
import statistics

class PriceAnalytics:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'product-prices',
            bootstrap_servers=['localhost:9092'],
            group_id='price-analytics',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        self.alert_producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Store price history for analytics
        self.price_history = defaultdict(list)
        self.user_watchlists = {
            'user_1': ['laptop-1', 'phone-1'],
            'user_2': ['headphones-1', 'laptop-1']
        }
        self.price_thresholds = {
            'laptop-1': 900,  # Alert if below $900
            'phone-1': 650,   # Alert if below $650
            'headphones-1': 180  # Alert if below $180
        }
    
    def calculate_price_trend(self, product_id):
        history = self.price_history[product_id]
        if len(history) < 3:
            return "insufficient_data"
        
        recent_prices = [p['price'] for p in history[-5:]]  # Last 5 prices
        
        if len(recent_prices) >= 3:
            slope = (recent_prices[-1] - recent_prices[0]) / len(recent_prices)
            if slope > 5:
                return "rising"
            elif slope < -5:
                return "falling"
            else:
                return "stable"
        
        return "stable"
    
    def detect_anomalies(self, product_id, current_price):
        history = self.price_history[product_id]
        if len(history) < 10:
            return False
        
        historical_prices = [p['price'] for p in history[:-1]]  # Exclude current
        
        mean_price = statistics.mean(historical_prices)
        std_price = statistics.stdev(historical_prices)
        
        # Anomaly if price is more than 2 standard deviations away
        threshold = 2 * std_price
        return abs(current_price - mean_price) > threshold
    
    def generate_alerts(self, price_data):
        product_id = price_data['product_id']
        current_price = price_data['price']
        
        alerts = []
        
        # Check price drop alerts
        if product_id in self.price_thresholds:
            threshold = self.price_thresholds[product_id]
            if current_price <= threshold:
                alert = {
                    'alert_type': 'price_drop',
                    'product_id': product_id,
                    'current_price': current_price,
                    'threshold': threshold,
                    'savings': threshold - current_price,
                    'timestamp': price_data['timestamp']
                }
                alerts.append(alert)
        
        # Check for anomalies
        if self.detect_anomalies(product_id, current_price):
            alert = {
                'alert_type': 'price_anomaly',
                'product_id': product_id,
                'current_price': current_price,
                'timestamp': price_data['timestamp']
            }
            alerts.append(alert)
        
        return alerts
    
    def process_prices(self):
        print("Starting price analytics...")
        
        for message in self.consumer:
            price_data = message.value
            product_id = price_data['product_id']
            
            # Store in history
            self.price_history[product_id].append(price_data)
            
            # Keep only last 50 entries per product
            if len(self.price_history[product_id]) > 50:
                self.price_history[product_id] = self.price_history[product_id][-50:]
            
            # Calculate analytics
            trend = self.calculate_price_trend(product_id)
            
            print(f"📊 {product_id}: ${price_data['price']} | Trend: {trend}")
            
            # Generate and send alerts
            alerts = self.generate_alerts(price_data)
            for alert in alerts:
                self.alert_producer.send('price-alerts', alert)
                print(f"🚨 Alert generated: {alert['alert_type']} for {product_id}")

analytics = PriceAnalytics()
analytics.process_prices()
````

````python
from kafka import KafkaConsumer
import json
import sqlite3
from datetime import datetime

class DashboardDataProcessor:
    def __init__(self):
        self.price_consumer = KafkaConsumer(
            'product-prices',
            bootstrap_servers=['localhost:9092'],
            group_id='dashboard-prices',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        self.alert_consumer = KafkaConsumer(
            'price-alerts',
            bootstrap_servers=['localhost:9092'],
            group_id='dashboard-alerts',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Initialize SQLite for dashboard data
        self.init_database()
    
    def init_database(self):
        self.conn = sqlite3.connect('dashboard.db', check_same_thread=False)
        
        # Create tables
        self.conn.execute('''
            CREATE TABLE IF NOT EXISTS prices (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                product_id TEXT,
                platform TEXT,
                price REAL,
                timestamp INTEGER,
                availability TEXT
            )
        ''')
        
        self.conn.execute('''
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                alert_type TEXT,
                product_id TEXT,
                current_price REAL,
                timestamp INTEGER,
                details TEXT
            )
        ''')
        
        self.conn.commit()
    
    def process_price_data(self):
        print("Processing prices for dashboard...")
        
        for message in self.price_consumer:
            price_data = message.value
            
            # Store in database
            self.conn.execute('''
                INSERT INTO prices (product_id, platform, price, timestamp, availability)
                VALUES (?, ?, ?, ?, ?)
            ''', (
                price_data['product_id'],
                price_data['platform'],
                price_data['price'],
                price_data['timestamp'],
                price_data['availability']
            ))
            self.conn.commit()
            
            print(f"💾 Stored price data: {price_data['product_id']} - ${price_data['price']}")
    
    def process_alerts(self):
        print("Processing alerts for dashboard...")
        
        for message in self.alert_consumer:
            alert_data = message.value
            
            # Store alert
            self.conn.execute('''
                INSERT INTO alerts (alert_type, product_id, current_price, timestamp, details)
                VALUES (?, ?, ?, ?, ?)
            ''', (
                alert_data['alert_type'],
                alert_data['product_id'],
                alert_data['current_price'],
                alert_data['timestamp'],
                json.dumps(alert_data)
            ))
            self.conn.commit()
            
            print(f"🔔 Stored alert: {alert_data['alert_type']} for {alert_data['product_id']}")

# Run both processors (you'd typically run these in separate processes)
import threading

processor = DashboardDataProcessor()

# Start price processing in separate thread
price_thread = threading.Thread(target=processor.process_price_data)
price_thread.daemon = True
price_thread.start()

# Start alert processing
processor.process_alerts()
````

## 🛠️ Setup Instructions

### 1. Start Kafka Infrastructure

````bash
# Create docker-compose.yml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

# Start services
docker-compose up -d
````

### 2. Create Topics

````bash
# Product prices topic
docker exec -it kafka kafka-topics --create --topic product-prices --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Price alerts topic
docker exec -it kafka kafka-topics --create --topic price-alerts --bootstrap-server localhost:9092 --partitions 2 --replication-factor 1

# Verify topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
````

### 3. Install Dependencies

````bash
pip install kafka-python yfinance beautifulsoup4 requests sqlite3
````

### 4. Run the Pipeline

````bash
# Terminal 1: Start price scraper
python price_scraper.py

# Terminal 2: Start analytics
python price_analytics.py

# Terminal 3: Start dashboard processor
python dashboard_data.py

# Terminal 4: Monitor messages
docker exec -it kafka kafka-console-consumer --topic product-prices --from-beginning --bootstrap-server localhost:9092
````

## 🎓 Learning Progression

### Week 1: **Basic Messaging**
- Simple producer/consumer
- Understanding topics
- Message serialization

### Week 2: **Scaling Concepts**
- Partitions and consumer groups
- Load balancing
- Offset management

### Week 3: **Stream Processing**
- Real-time analytics
- Windowing operations
- State management

### Week 4: **Integration Patterns**
- Multiple topics
- Event sourcing
- CQRS patterns

### Week 5-6: **Production Concepts**
- Error handling and retries
- Monitoring and metrics
- Performance tuning

## 🚀 Next Steps

After mastering these projects:

1. **Add Apache Spark** for complex analytics
2. **Implement Schema Registry** for data governance
3. **Add Kafka Connect** for database integration
4. **Deploy on Kubernetes** for production scaling
5. **Implement Kafka Streams** for advanced processing

Each project builds on previous concepts, giving you hands-on experience with Kafka's core features and real-world usage patterns!