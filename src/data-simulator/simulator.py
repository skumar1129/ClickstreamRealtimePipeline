import os
import json
import random
import time
import sys
from confluent_kafka import Producer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic
import uuid

# --- Environment Variables ---
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
TOPIC_NAME = os.environ.get("TOPIC_NAME", "clickstream_raw")
EVENTS_PER_SECOND = int(os.environ.get("EVENTS_PER_SECOND", 5000))

if not KAFKA_BOOTSTRAP_SERVERS:
    print("ERROR: KAFKA_BOOTSTRAP_SERVERS environment variable not set.")
    sys.exit(1)

print(f"--- Kafka Clickstream Simulator ---")
print(f"BOOTSTRAP_SERVERS: {KAFKA_BOOTSTRAP_SERVERS}")
print(f"TOPIC_NAME:        {TOPIC_NAME}")
print(f"EVENTS_PER_SECOND: {EVENTS_PER_SECOND}")
print("---------------------------------")


# --- Kafka Configuration ---
# These settings are required for MSK IAM authentication
config = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'AWS_MSK_IAM',
    'sasl.jaas.config': 'software.amazon.msk.auth.iam.IAMLoginModule required;',
    'sasl.client.callback.handler.class': 'software.amazon.msk.auth.iam.IAMClientCallbackHandler',
    
    # --- High Throughput Producer Settings ---
    'linger.ms': 100,             # Batch messages for 100ms
    'batch.size': 1024 * 1024,    # 1MB batch size
    'compression.type': 'lz4',    # Efficient compression
    'acks': '1'                   # We prioritize throughput over 0 data loss for a simulator
}

# --- Sample Data ---
PAGES = ['/home', '/products/1', '/products/2', '/cart', '/checkout', '/blog/post-1', '/search?q=kafka']
ACTIONS = ['view', 'add_to_cart', 'click_banner', 'scroll']
USER_COUNT = 5000 # Simulate a pool of 5000 active users

# --- Helper Functions ---

def create_topic_if_not_exists(admin_client, topic_name):
    """Creates a topic if it doesn't already exist."""
    print(f"Checking if topic '{topic_name}' exists...")
    cluster_metadata = admin_client.list_topics(timeout=10)
    if topic_name in cluster_metadata.topics:
        print(f"Topic '{topic_name}' already exists.")
        return

    print(f"Topic '{topic_name}' does not exist. Creating...")
    new_topic = NewTopic(
        topic_name, 
        num_partitions=24,  # High partition count for parallelism
        replication_factor=3 # Standard for production HA
    )
    
    fs = admin_client.create_topics([new_topic])
    try:
        fs[topic_name].result()  # Wait for operation to complete
        print(f"Topic '{topic_name}' created successfully.")
    except Exception as e:
        if e.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
            print(f"Topic '{topic_name}' was created by another instance.")
        else:
            print(f"Failed to create topic '{topic_name}': {e}")
            sys.exit(1)


def delivery_report(err, msg):
    """Called once for each message produced to indicate delivery result."""
    if err is not None:
        print(f"Message delivery failed: {err}")
    # else:
    #     print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def generate_clickstream_event():
    """Generates a single fake clickstream event."""
    user_id = f"user_{random.randint(1, USER_COUNT)}"
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "timestamp": int(time.time() * 1000), # Millisecond timestamp
        "page": random.choice(PAGES),
        "action": random.choice(ACTIONS),
        "device": random.choice(["mobile", "desktop", "tablet"])
    }

# --- Main Simulation Loop ---
def run_simulator():
    try:
        producer = Producer(config)
    except Exception as e:
        print(f"Failed to create Kafka Producer: {e}")
        print("Ensure Java is installed and aws-msk-iam-auth.jar is in the CLASSPATH if running locally.")
        sys.exit(1)
        
    print("Kafka Producer created.")

    # We calculate sleep time based on target EPS
    # This is a simple rate limiter. For true high-throughput,
    # we'd just blast messages and rely on the producer's internal buffering.
    sleep_time = 1.0 / EVENTS_PER_SECOND if EVENTS_PER_SECOND > 0 else 0
    event_count = 0
    start_time = time.time()

    print(f"Starting simulation, producing ~{EVENTS_PER_SECOND} events/sec...")

    while True:
        try:
            event = generate_clickstream_event()
            event_data = json.dumps(event)
            
            # Produce the message
            # Keying by user_id ensures all events for a user go to the same partition
            producer.produce(
                TOPIC_NAME, 
                key=event["user_id"].encode('utf-8'), 
                value=event_data.encode('utf-8'), 
                callback=delivery_report
            )
            
            # producer.poll(0) triggers callbacks
            # In a high-throughput scenario, it's better to poll less frequently
            # or in a separate thread. Here we do it every 1000 messages.
            if event_count % 1000 == 0:
                producer.poll(0) 

            event_count += 1

            if sleep_time > 0:
                time.sleep(sleep_time)
            
            if event_count % EVENTS_PER_SECOND == 0:
                end_time = time.time()
                duration = end_time - start_time
                print(f"Produced {event_count} events in {duration:.2f}s (Actual EPS: {event_count/duration:.2f})")
                start_time = time.time()
                event_count = 0


        except BufferError:
            print("Producer queue is full. Flushing queue...")
            producer.flush(10) # Wait up to 10s to flush
            print("Queue flushed. Resuming.")
        except KeyboardInterrupt:
            print("\nShutting down simulator...")
            break
        except Exception as e:
            print(f"An error occurred: {e}")
            time.sleep(5) # Wait before retrying

    print("Flushing final messages...")
    producer.flush(30) # Wait up to 30s for final messages
    print("Simulation stopped.")

if __name__ == "__main__":
    # --- Admin Client to create topic ---
    # This requires different permissions than the producer
    admin_config = config.copy()
    try:
        admin_client = AdminClient(admin_config)
        create_topic_if_not_exists(admin_client, TOPIC_NAME)
        create_topic_if_not_exists(admin_client, "processing_dlq") # Create DLQ topic too
    except Exception as e:
        print(f"Failed to create Admin Client: {e}. Assuming topics exist.")
        
    run_simulator()
