import time
from data_ride_generation import generate_uber_ride_confirmation
from event_simulator import create_ride_events
from eventhub_producer import EventHubSender
import os




def create_scheduled_events(ride):
    events = create_ride_events(ride)
    now = time.time()
    return [
        (now, events[0]),          # requested immediately
        (now + 5, events[1]),      # assigned after 5 sec
        (now + 10, events[2]),     # started after 5 sec
        (now + 20, events[3])      # completed after 10 sec
    ]

def main():
    
    # TOTAL_RIDES = 250            ######################## Edit based on the target
    TOTAL_RIDES = int(os.getenv("TOTAL_RIDES", "250"))
    RIDE_INTERVAL = 5
    pending_events = []
    generated_rides = 0
    next_ride_time = time.time()
    sender = EventHubSender()
    ride_lookup = {}
    while generated_rides < TOTAL_RIDES or pending_events:
        current_time = time.time()
        # Generate new ride every 5 seconds
        if (
            generated_rides < TOTAL_RIDES
            and current_time >= next_ride_time
        ):
            ride = generate_uber_ride_confirmation()
            ride_lookup[ride["ride_id"]] = generated_rides + 1
            pending_events.extend(create_scheduled_events(ride))
            generated_rides += 1
            print(
                f"Ride {generated_rides} generated | "
                f"Ride ID: {ride['ride_id']}"
            )
            next_ride_time += RIDE_INTERVAL
        # Send due events
        events_sent = []
        for send_time, event in pending_events:
            if current_time >= send_time:
                sender.send_event(event)
                ride_number = ride_lookup.get(event["ride_id"], "Unknown")
                print(
                    f"Ride {ride_number} | "
                    f"{event['event_type']} | "
                    f"{event['ride_id']}")
                events_sent.append(
                    (send_time, event)
                )
        for event in events_sent:
            pending_events.remove(event)
        time.sleep(1)
    sender.close()


if __name__ == "__main__":
    main()