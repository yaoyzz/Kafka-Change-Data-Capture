from confluent_kafka.admin import AdminClient, NewTopic, ConfigResource

class cdcClient(AdminClient):
    """
    Extended AdminClient for managing Kafka topics (CDC + DLQ) with partitions.
    """

    def __init__(self, bootstrap="localhost:29092"):
        config = {"bootstrap.servers": bootstrap}
        super().__init__(config)

    def topic_exists(self, topic):
        metadata = self.list_topics(timeout=5)
        for t in iter(metadata.topics.values()):
            if t.topic == topic:
                return True
        return False

    def create_topic(self, topic, num_partitions=3, replication_factor=1):
        new_topic = NewTopic(topic, num_partitions=num_partitions, replication_factor=replication_factor)
        result_dict = self.create_topics([new_topic])
        for t, future in result_dict.items():
            try:
                future.result()
                print(f"Topic '{t}' created with {num_partitions} partitions (RF={replication_factor})")
            except Exception as e:
                print(f"Failed to create topic '{t}': {e}")

    def delete_topic(self, topics):
        fs = self.delete_topics(topics, operation_timeout=5)
        for topic, f in fs.items():
            try:
                f.result()
                print(f"Topic '{topic}' deleted")
            except Exception as e:
                print(f"Failed to delete topic '{topic}': {e}")

    def get_consumer_group_size(self, group_id):
        group_metadata = self.list_groups(timeout=5)
        for group in group_metadata:
            if group.id == group_id:
                return len(group.members)
        return 0


if __name__ == "__main__":
    client = cdcClient()
    employee_topic_name = "bf_employee_cdc"
    dlq_topic_name = "bf_employee_cdc_dlq"
    num_partitions = 3

    for t in [employee_topic_name, dlq_topic_name]:
        if client.topic_exists(t):
            client.delete_topic([t])

    # Create fresh topics
    client.create_topic(employee_topic_name, num_partitions)
    client.create_topic(dlq_topic_name, num_partitions)
