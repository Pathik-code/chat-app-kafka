import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

class Config:
    """Application configuration"""
    
    # Flask Configuration
    SECRET_KEY = os.getenv('SECRET_KEY', 'dev-secret-key-change-in-production')
    DEBUG = os.getenv('FLASK_DEBUG', 'False').lower() == 'true'
    
    # Database Configuration
    DB_HOST = os.getenv('DB_HOST', 'localhost')
    DB_PORT = int(os.getenv('DB_PORT', '5432'))
    DB_NAME = os.getenv('DB_NAME', 'chatapp')
    DB_USER = os.getenv('DB_USER', 'chatuser')
    DB_PASSWORD = os.getenv('DB_PASSWORD', 'chatpass123')
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    KAFKA_CONSUMER_GROUP = os.getenv('KAFKA_CONSUMER_GROUP', 'chat-web-app')
    KAFKA_TOPIC_MESSAGES = os.getenv('KAFKA_TOPIC_MESSAGES', 'group-messages')
    KAFKA_TOPIC_NOTIFICATIONS = os.getenv('KAFKA_TOPIC_NOTIFICATIONS', 'notifications')
    
    # Application Settings
    MAX_CONTENT_LENGTH = 16 * 1024 * 1024  # 16MB max file upload
    MESSAGES_PER_PAGE = 50
    MAX_GROUP_MEMBERS = 100
    
    # Security Settings
    PASSWORD_MIN_LENGTH = 6
    SESSION_TIMEOUT = 3600  # 1 hour in seconds
    
    @property
    def DATABASE_CONFIG(self):
        """Get database configuration as dict"""
        return {
            'host': self.DB_HOST,
            'port': self.DB_PORT,
            'database': self.DB_NAME,
            'user': self.DB_USER,
            'password': self.DB_PASSWORD
        }
    
    @property
    def KAFKA_PRODUCER_CONFIG(self):
        """Get Kafka producer configuration"""
        return {
            'bootstrap.servers': self.KAFKA_BOOTSTRAP_SERVERS,
            'client.id': 'chat-producer',
            'acks': 'all',
            'retries': 3,
            'retry.backoff.ms': 1000,
            'linger.ms': 10,
            'batch.size': 16384,
            'buffer.memory': 33554432
        }
    
    @property
    def KAFKA_CONSUMER_CONFIG(self):
        """Get Kafka consumer configuration"""
        return {
            'bootstrap.servers': self.KAFKA_BOOTSTRAP_SERVERS,
            'group.id': self.KAFKA_CONSUMER_GROUP,
            'auto.offset.reset': 'latest',
            'enable.auto.commit': True,
            'auto.commit.interval.ms': 1000,
            'session.timeout.ms': 30000,
            'heartbeat.interval.ms': 10000
        }


class DevelopmentConfig(Config):
    """Development configuration"""
    DEBUG = True
    DB_HOST = 'localhost'


class ProductionConfig(Config):
    """Production configuration"""
    DEBUG = False
    # Production settings would override base config


class TestingConfig(Config):
    """Testing configuration"""
    TESTING = True
    DB_NAME = 'chatapp_test'
    KAFKA_CONSUMER_GROUP = 'chat-test-app'


# Configuration dictionary
config = {
    'development': DevelopmentConfig,
    'production': ProductionConfig,
    'testing': TestingConfig,
    'default': DevelopmentConfig
}
