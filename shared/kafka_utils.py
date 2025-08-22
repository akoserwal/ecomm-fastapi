import json
import logging
from datetime import datetime
from typing import Dict, Any, Callable
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def json_serializer(obj):
    """Custom JSON serializer that handles datetime objects"""
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")

class KafkaEventProducer:
    def __init__(self, bootstrap_servers: str = 'localhost:9092'):
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=[bootstrap_servers],
                value_serializer=lambda v: json.dumps(v, default=json_serializer).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                retries=5,
                acks='all',
                max_in_flight_requests_per_connection=1
            )
            logger.info(f"Kafka producer created with bootstrap_servers: {bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to create Kafka producer: {e}")
            raise
    
    def publish_event(self, topic: str, event_data: Dict[str, Any], key: str = None):
        try:
            logger.info(f"Publishing event to topic '{topic}' with key '{key}'")
            logger.debug(f"Event data: {event_data}")
            
            future = self.producer.send(topic, value=event_data, key=key)
            result = future.get(timeout=10)
            
            logger.info(f"✅ Event successfully published to topic '{topic}' - partition: {result.partition}, offset: {result.offset}")
            return result
        except KafkaError as e:
            logger.error(f"❌ Failed to publish event to topic '{topic}': {e}")
            raise
        except Exception as e:
            logger.error(f"❌ Unexpected error publishing to topic '{topic}': {e}")
            raise
    
    def close(self):
        self.producer.close()

class KafkaEventConsumer:
    def __init__(self, topics: list, group_id: str, bootstrap_servers: str = 'localhost:9092'):
        try:
            self.consumer = KafkaConsumer(
                *topics,
                group_id=group_id,
                bootstrap_servers=[bootstrap_servers],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                consumer_timeout_ms=10000,  # 10 second timeout
                session_timeout_ms=30000,
                heartbeat_interval_ms=3000
            )
            self.handlers = {}
            logger.info(f"Kafka consumer created for topics: {topics} with group_id: {group_id}")
        except Exception as e:
            logger.error(f"Failed to create Kafka consumer: {e}")
            raise
    
    def register_handler(self, event_type: str, handler: Callable):
        self.handlers[event_type] = handler
    
    def start_consuming(self):
        logger.info(f"Starting consumer for topics: {self.consumer.subscription()}")
        logger.info(f"Consumer group: {self.consumer.config['group_id']}")
        
        try:
            # Check if topics exist
            topics = self.consumer.topics()
            logger.info(f"Available topics: {list(topics)}")
            
            message_count = 0
            while True:
                try:
                    for message in self.consumer:
                        if message is None:
                            continue
                            
                        message_count += 1
                        logger.info(f"Received message #{message_count} from topic: {message.topic}")
                        
                        try:
                            event_data = message.value
                            event_type = event_data.get('event_type')
                            logger.info(f"Processing event: {event_type}")
                            
                            if event_type in self.handlers:
                                try:
                                    self.handlers[event_type](event_data)
                                    logger.info(f"Successfully processed event: {event_type}")
                                except Exception as e:
                                    logger.error(f"Error processing event {event_type}: {e}")
                            else:
                                logger.warning(f"No handler found for event type: {event_type}")
                                logger.info(f"Available handlers: {list(self.handlers.keys())}")
                                
                        except Exception as e:
                            logger.error(f"Error parsing message: {e}")
                            logger.error(f"Raw message: {message}")
                            
                except StopIteration:
                    # Consumer timeout - continue loop to keep listening
                    logger.debug("Consumer timeout - continuing to listen for messages")
                    continue
                    
        except KeyboardInterrupt:
            logger.info("Consumer stopped by user")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            logger.info("Closing consumer")
            self.consumer.close()