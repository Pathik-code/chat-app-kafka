FROM confluentinc/cp-kafka:7.4.0

# Create required directories
USER root
RUN mkdir -p /var/lib/kafka/data /etc/kafka

# Set environment variables for Zookeeper mode
ENV KAFKA_BROKER_ID=1
ENV KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181
ENV KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092
ENV KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT
ENV KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT
ENV KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
ENV KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1
ENV KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1
ENV KAFKA_LOG_DIRS=/var/lib/kafka/data
ENV KAFKA_AUTO_CREATE_TOPICS_ENABLE=true

# Fix permissions
RUN chown -R appuser:appuser /var/lib/kafka

# Switch back to appuser
USER appuser

# Expose Kafka port
EXPOSE 9092

# Use the default entrypoint (this is the fix)
CMD ["/etc/confluent/docker/run"]