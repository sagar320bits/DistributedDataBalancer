from kafka import KafkaConsumer, TopicPartition
import json
import sys
import base64
import time
import os

def get_write_speed():
    # This writes a file and uses the filesize/time to guess write-speed on current drive
    st_to_write = "faferfvjhgrf,bu,ferfreuu4fr37fbv,e8qlf83l8rqT@6ikg"
    start_timer = time.time()
    try:
        fname = 'wrtcheck.txt'
        with open(fname, 'w') as f:
            for k in range(100000):
                for q in st_to_write:
                    f.write(q)
        end_timer = time.time()
        size = os.stat(fname).st_size
        os.remove(fname)
        d = size // (end_timer - start_timer)
        return int(d)
    except Exception as e:
        print("Error computing write speed:", e)
        return None

def main():
    # ————— CONFIGURATION SECTION —————
    bootstrap_server = 'localhost:9092'  # TODO: change if your Kafka broker is elsewhere
    partition_numbers = [0]             # TODO: choose partition(s) you want
    
    # directory where you will store data
    data_dir = os.path.join(os.getcwd(), "data")
    if not os.path.exists(data_dir):
        os.makedirs(data_dir)

    disk_speed = get_write_speed()
    print(f"Detected write speed: {disk_speed}")

    # Choose topic name based on write speed
    if isinstance(disk_speed, int) and disk_speed >= 1_000_000:
        topic = 'hello_world'            # removed trailing dot for ease
    else:
        topic = 'topic_2'                # TODO: ensure this topic exists in your local Kafka

    print(f"Using topic: {topic}")

    # Initialize KafkaConsumer
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_server,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        group_id="Consumer_Group_1"       # TODO: change consumer group id if you want
    )

    # Manual partition assignment (instead of subscribe)
    partitions_to_assign = [
        TopicPartition(topic, p) for p in partition_numbers
    ]
    consumer.assign(partitions_to_assign)
    print(f"Assigned partitions: {partitions_to_assign}")

    # ————— CONSUME LOOP —————
    try:
        for msg in consumer:
            # Expecting message.value to be a dict like {'name': filename, 'img': base64string}
            file_name = msg.value.get('name')
            img_base64 = msg.value.get('img')
            if file_name is None or img_base64 is None:
                print(f"Skipping message with unexpected format: {msg.value}")
                continue

            img_data = base64.b64decode(img_base64)

            metadata = {
                'filename': file_name,
                'topic': topic,
                'consumer_group': "Consumer_Group_1",
                'partition_number': msg.partition,
                'offset': msg.offset
            }

            file_path = os.path.join(data_dir, file_name)
            with open(file_path, mode='wb') as f:
                f.write(img_data)

            print("Saved file:", file_path)
            print("Metadata:", metadata)

    except KeyboardInterrupt:
        print("Interrupted by user, shutting down consumer…")
    finally:
        consumer.close()
        print("Consumer closed.")
        sys.exit(0)

if __name__ == "__main__":
    main()
