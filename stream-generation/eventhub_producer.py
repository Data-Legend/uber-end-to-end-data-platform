import json
import os

from dotenv import load_dotenv

from azure.eventhub import EventHubProducerClient, EventData

load_dotenv()

CONNECTION_STRING=os.getenv("CONNECTION_STRING")
EVENT_HUBNAME=os.getenv("EVENT_HUBNAME")

class EventHubSender:
    def __init__(self):
        self.producer = (EventHubProducerClient.from_connection_string(conn_str=CONNECTION_STRING, eventhub_name=EVENT_HUBNAME))

    def send_event(self, event):
        batch = self.producer.create_batch()
        batch.add(EventData(json.dumps(event, default=str)))
        self.producer.send_batch(batch)

        print(
            f"Sent: {event['event_type']} | "
            f"Ride: {event['ride_id']}")

    def close(self):
        self.producer.close()