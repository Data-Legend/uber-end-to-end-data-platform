import uuid
from datetime import datetime


def create_ride_events(ride):

    ride_requested = {
        "event_id": str(uuid.uuid4()),
        "event_type": "ride_requested",
        "event_timestamp": ride["booking_timestamp"],

        "ride_id": ride["ride_id"],
        "confirmation_number": ride["confirmation_number"],

        "passenger_id": ride["passenger_id"],
        "passenger_name": ride["passenger_name"],
        "passenger_email": ride["passenger_email"],
        "passenger_phone": ride["passenger_phone"],

        "pickup_location_id": ride["pickup_location_id"],
        "dropoff_location_id": ride["dropoff_location_id"],

        "pickup_city_id": ride["pickup_city_id"],
        "dropoff_city_id": ride["dropoff_city_id"],

        "pickup_address": ride["pickup_address"],
        "pickup_latitude": ride["pickup_latitude"],
        "pickup_longitude": ride["pickup_longitude"],

        "dropoff_address": ride["dropoff_address"],
        "dropoff_latitude": ride["dropoff_latitude"],
        "dropoff_longitude": ride["dropoff_longitude"],

        "payment_method_id": ride["payment_method_id"],
        "booking_timestamp": ride["booking_timestamp"]
    }

    driver_assigned = {
        "event_id": str(uuid.uuid4()),
        "event_type": "driver_assigned",
        "event_timestamp": ride["booking_timestamp"],

        "ride_id": ride["ride_id"],

        "driver_id": ride["driver_id"],
        "driver_name": ride["driver_name"],
        "driver_phone": ride["driver_phone"],
        "driver_license": ride["driver_license"],
        "driver_rating": ride["driver_rating"],

        "vehicle_id": ride["vehicle_id"],
        "vehicle_type_id": ride["vehicle_type_id"],
        "vehicle_make_id": ride["vehicle_make_id"],

        "vehicle_model": ride["vehicle_model"],
        "vehicle_color": ride["vehicle_color"],
        "license_plate": ride["license_plate"]
    }

    ride_started = {
        "event_id": str(uuid.uuid4()),
        "event_type": "ride_started",
        "event_timestamp": ride["pickup_timestamp"],

        "ride_id": ride["ride_id"],
        "driver_id": ride["driver_id"],

        "pickup_timestamp": ride["pickup_timestamp"],
        "ride_status_id": ride["ride_status_id"]
    }

    ride_completed = {
        "event_id": str(uuid.uuid4()),
        "event_type": "ride_completed",
        "event_timestamp": ride["dropoff_timestamp"],

        "ride_id": ride["ride_id"],
        "cancellation_reason_id": ride["cancellation_reason_id"],

        "dropoff_timestamp": ride["dropoff_timestamp"],

        "distance_miles": ride["distance_miles"],
        "duration_minutes": ride["duration_minutes"],

        "base_fare": ride["base_fare"],
        "distance_fare": ride["distance_fare"],
        "time_fare": ride["time_fare"],
        "surge_multiplier": ride["surge_multiplier"],

        "subtotal": ride["subtotal"],
        "tip_amount": ride["tip_amount"],
        "total_fare": ride["total_fare"],

        "rating": ride["rating"]
    }

    return [
        ride_requested,
        driver_assigned,
        ride_started,
        ride_completed
    ]