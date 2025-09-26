# E-commerce Price Intelligence System

## Project Overview

A comprehensive real-time data pipeline that scrapes product pricing data from multiple e-commerce platforms, processes it through Apache Kafka and PySpark, and presents actionable insights through an interactive dashboard.

### Architecture
```
Web Scrapers → Apache Kafka → PySpark Streaming → PostgreSQL → Streamlit Dashboard
```

## Features

- 🕷️ **Multi-Platform Scraping**: Amazon, Flipkart, eBay product data extraction
- ⚡ **Real-time Processing**: Kafka streaming with PySpark analytics
- 📊 **Advanced Analytics**: Price trends, anomaly detection, cross-platform comparison
- 🚨 **Smart Alerts**: Automated price drop notifications and anomaly detection
- 📈 **Interactive Dashboard**: Real-time visualizations and insights
- 🐳 **Containerized**: Docker-based deployment for easy scaling

## Technology Stack

| Component | Technology |
|-----------|------------|
| **Scraping** | Python, BeautifulSoup, Requests, Selenium |
| **Message Queue** | Apache Kafka, Zookeeper |
| **Stream Processing** | Apache Spark, PySpark |
| **Database** | PostgreSQL |
| **Dashboard** | Streamlit, Plotly |
| **Containerization** | Docker, Docker Compose |
| **Orchestration** | Apache Airflow (Optional) |

## Project Structure

```
ecommerce-price-intelligence/
├── README.md
├── requirements.txt
├── docker-compose.yml
├── .env.example
├── .gitignore
│
├── config/
│   ├── __init__.py
│   ├── settings.py
│   └── kafka_config.py
│
├── scrapers/
│   ├── __init__.py
│   ├── base_scraper.py
│   ├── amazon_scraper.py
│   ├── flipkart_scraper.py
│   ├── ebay_scraper.py
│   └── scraper_manager.py
│
├── kafka/
│   ├── __init__.py
│   ├── producer.py
│   ├── consumer.py
│   └── topics.py
│
├── spark_processing/
│   ├── __init__.py
│   ├── price_analytics.py
│   ├── ml_models.py
│   ├── anomaly_detection.py
│   └── data_quality.py
│
├── database/
│   ├── __init__.py
│   ├── models.py
│   ├── connection.py
│   └── migrations/
│       └── create_tables.sql
│
├── dashboard/
│   ├── __init__.py
│   ├── streamlit_app.py
│   ├── charts.py
│   └── utils.py
│
├── utils/
│   ├── __init__.py
│   ├── logger.py
│   ├── helpers.py
│   └── validators.py
│
├── tests/
│   ├── __init__.py
│   ├── test_scrapers.py
│   ├── test_kafka.py
│   └── test_analytics.py
│
├── logs/
├── data/
│   ├── raw/
│   ├── processed/
│   └── models/
│
└── deployment/
    ├── Dockerfile
    ├── kubernetes/
    └── monitoring/
```

## Quick Start

### Prerequisites

- Python 3.8+
- Docker & Docker Compose
- Git

### Installation

1. **Clone the repository**
   ```bash
   git clone https://github.com/yourusername/ecommerce-price-intelligence.git
   cd ecommerce-price-intelligence
   ```

2. **Set up environment**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```

3. **Configure environment variables**
   ```bash
   cp .env.example .env
   # Edit .env with your configurations
   ```

4. **Start infrastructure services**
   ```bash
   docker-compose up -d
   ```

5. **Initialize database**
   ```bash
   psql -h localhost -U admin -d ecommerce_analytics -f database/migrations/create_tables.sql
   ```

6. **Create Kafka topics**
   ```bash
   docker exec -it kafka kafka-topics --create --topic product_prices --bootstrap-server localhost:9092 --partitions 3
   docker exec -it kafka kafka-topics --create --topic price_alerts --bootstrap-server localhost:9092 --partitions 3
   ```

## Usage

### 1. Start Data Collection

```bash
# Start web scrapers
python scrapers/scraper_manager.py
```

### 2. Start Stream Processing

```bash
# Start PySpark analytics
python spark_processing/price_analytics.py
```

### 3. Launch Dashboard

```bash
# Start Streamlit dashboard
streamlit run dashboard/streamlit_app.py
```

### 4. Monitor System

Access the dashboard at `http://localhost:8501` to view:
- Real-time price trends
- Cross-platform price comparisons
- Best deals and savings opportunities
- Price alerts and anomalies

## Configuration

### Environment Variables

```bash
# Database Configuration
DB_HOST=localhost
DB_PORT=5432
DB_NAME=ecommerce_analytics
DB_USER=admin
DB_PASSWORD=password

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Scraping Configuration
SCRAPING_DELAY=2.0
MAX_RETRIES=3
TIMEOUT=30

# Spark Configuration
SPARK_MASTER=local[*]
CHECKPOINT_LOCATION=./data/checkpoints
```

### Product URLs Configuration

Edit `scrapers/scraper_manager.py` to add product URLs to monitor:

```python
product_urls = {
    'amazon': [
        'https://www.amazon.com/dp/B08N5WRWNW',  # Echo Dot
        'https://www.amazon.com/dp/B07XJ8C8F7',  # Fire TV Stick
        # Add more URLs
    ],
    'flipkart': [
        # Add Flipkart URLs
    ],
    'ebay': [
        # Add eBay URLs
    ]
}
```

## Development Guide

### Adding New Scrapers

1. **Create scraper class**
   ```python
   # scrapers/new_site_scraper.py
   from scrapers.base_scraper import BaseScraper
   
   class NewSiteScraper(BaseScraper):
       def __init__(self):
           super().__init__("new_site")
       
       def extract_product_data(self, soup, url):
           # Implement extraction logic
           pass
   ```

2. **Register in manager**
   ```python
   # scrapers/scraper_manager.py
   from scrapers.new_site_scraper import NewSiteScraper
   
   self.scrapers['new_site'] = NewSiteScraper()
   ```

### Adding New Analytics

1. **Extend analytics class**
   ```python
   # spark_processing/price_analytics.py
   def new_analysis_function(self):
       # Implement new analytics logic
       pass
   ```

2. **Add to streaming pipeline**
   ```python
   new_analysis = self.new_analysis_function()
   new_query = new_analysis.writeStream.start()
   ```

### Testing

```bash
# Run unit tests
pytest tests/

# Run specific test file
pytest tests/test_scrapers.py -v

# Run with coverage
pytest --cov=scrapers tests/test_scrapers.py
```

## Deployment

### Docker Deployment

```bash
# Build custom images
docker build -t ecommerce-scraper -f deployment/Dockerfile.scraper .
docker build -t ecommerce-analytics -f deployment/Dockerfile.analytics .

# Deploy with Docker Compose
docker-compose -f deployment/docker-compose.prod.yml up -d
```

### Kubernetes Deployment

```bash
# Apply Kubernetes manifests
kubectl apply -f deployment/kubernetes/

# Check deployment status
kubectl get pods -n ecommerce-analytics
```

## Monitoring & Maintenance

### Key Metrics

| Metric | Description | Target |
|--------|-------------|---------|
| Scraping Success Rate | % of successful scrapes | >95% |
| Processing Latency | Time from scrape to insight | <5 minutes |
| Data Freshness | Age of latest price data | <1 hour |
| Alert Accuracy | % of actionable alerts | >80% |

### Health Checks

```bash
# Check service status
docker-compose ps

# View logs
docker-compose logs -f kafka
docker-compose logs -f spark-processing

# Monitor Kafka topics
docker exec -it kafka kafka-console-consumer --topic product_prices --from-beginning --bootstrap-server localhost:9092
```

### Maintenance Tasks

#### Daily
- [ ] Check error logs for failures
- [ ] Verify data pipeline is running
- [ ] Monitor disk usage
- [ ] Review alert accuracy

#### Weekly
- [ ] Update product URL lists
- [ ] Analyze performance metrics
- [ ] Clean up old log files
- [ ] Review and optimize slow queries

#### Monthly
- [ ] Update dependencies
- [ ] Review storage costs
- [ ] Backup historical data
- [ ] Performance tuning

## Troubleshooting

### Common Issues

**1. Scraping Failures**
```bash
# Check for anti-bot measures
tail -f logs/scraper_amazon.log

# Solution: Update user agents or add delays
```

**2. Kafka Connection Issues**
```bash
# Verify Kafka is running
docker-compose ps kafka

# Check topic creation
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

**3. PySpark Processing Errors**
```bash
# Check Spark logs
tail -f logs/spark_processing.log

# Verify checkpoint directory
ls -la data/checkpoints/
```

**4. Database Connection Issues**
```bash
# Test PostgreSQL connection
psql -h localhost -U admin -d ecommerce_analytics -c "SELECT 1;"

# Check table creation
psql -h localhost -U admin -d ecommerce_analytics -c "\dt"
```

### Performance Optimization

**Scraping Optimization**
- Implement connection pooling
- Use async requests for concurrent scraping
- Add intelligent retry logic
- Implement circuit breakers

**Kafka Optimization**
- Increase partition count for high-throughput topics
- Tune batch.size and linger.ms
- Configure appropriate retention policies
- Monitor consumer lag

**Spark Optimization**
- Adjust spark.sql.shuffle.partitions
- Optimize checkpoint intervals
- Use appropriate trigger intervals
- Configure memory settings

**Database Optimization**
- Add appropriate indexes
- Implement table partitioning
- Regular VACUUM and ANALYZE
- Connection pooling

## API Documentation

### REST Endpoints

```bash
# Get latest prices
GET /api/v1/prices?product_id=ABC123

# Get price history
GET /api/v1/prices/history?product_id=ABC123&days=7

# Get best deals
GET /api/v1/deals?category=electronics

# Create price alert
POST /api/v1/alerts
{
  "product_id": "ABC123",
  "threshold": 29.99,
  "alert_type": "price_drop"
}
```

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

### Development Setup

```bash
# Install development dependencies
pip install -r requirements-dev.txt

# Install pre-commit hooks
pre-commit install

# Run code quality checks
black .
flake8 .
isort .
mypy .
```

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Acknowledgments

- Apache Kafka for robust message streaming
- Apache Spark for scalable data processing
- Streamlit for rapid dashboard development
- BeautifulSoup for web scraping capabilities

## Support

For support, email your-email@example.com or create an issue in the GitHub repository.

## Roadmap

### Version 2.0
- [ ] Machine Learning price prediction models
- [ ] Mobile app for price alerts
- [ ] API for third-party integrations
- [ ] Advanced sentiment analysis from reviews

### Version 3.0
- [ ] Multi-language support
- [ ] Global marketplace expansion
- [ ] Real-time recommendation engine
- [ ] Advanced fraud detection

---

**Built with ❤️ for the data engineering community**# chat-app-kafka
