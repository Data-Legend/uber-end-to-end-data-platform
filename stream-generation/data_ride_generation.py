import random
import uuid
import json
from datetime import datetime, timedelta
from faker import Faker
from azure.eventhub import EventHubProducerClient, EventData
import logging
from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file
import os
import pandas as pd

fake = Faker()

drivers = pd.read_csv("drivers.csv")
passengers = pd.read_csv("passengers.csv")
vehicles = pd.read_csv("vehicles.csv")

# Functions to select from them randomly
def random_driver():
    return drivers.sample(1).iloc[0]

def random_passenger():
    return passengers.sample(1).iloc[0]

def random_vehicle():
    return vehicles.sample(1).iloc[0]



PAYMENT_METHOD_MAPPING = [
    {'payment_method_id': 1, 'payment_method': 'Credit Card', 'is_card': True, 'requires_auth': True},
    {'payment_method_id': 2, 'payment_method': 'Debit Card', 'is_card': True, 'requires_auth': True},
    {'payment_method_id': 3, 'payment_method': 'Digital Wallet', 'is_card': False, 'requires_auth': False},
    {'payment_method_id': 4, 'payment_method': 'Cash', 'is_card': False, 'requires_auth': False}
]

RIDE_STATUS_MAPPING = [
    {'ride_status_id': 1, 'ride_status': 'Completed', 'is_completed': True},
    {'ride_status_id': 2, 'ride_status': 'Cancelled', 'is_completed': False}
]

PAYMENT_METHODS_LIST = [p['payment_method'] for p in PAYMENT_METHOD_MAPPING]
PAYMENT_METHOD_ID_MAP = {p['payment_method']: p['payment_method_id'] for p in PAYMENT_METHOD_MAPPING}

RIDE_STATUSES_LIST = [s['ride_status'] for s in RIDE_STATUS_MAPPING]
RIDE_STATUS_ID_MAP = {s['ride_status']: s['ride_status_id'] for s in RIDE_STATUS_MAPPING}

CITY_MAPPING = [
    {'city_id': 1, 'city': 'New York', 'state': 'NY', 'region': 'Northeast'},
    {'city_id': 2, 'city': 'Los Angeles', 'state': 'CA', 'region': 'West'},
    {'city_id': 3, 'city': 'Chicago', 'state': 'IL', 'region': 'Midwest'},
    {'city_id': 4, 'city': 'Houston', 'state': 'TX', 'region': 'South'},
    {'city_id': 5, 'city': 'Phoenix', 'state': 'AZ', 'region': 'Southwest'},
    {'city_id': 6, 'city': 'Philadelphia', 'state': 'PA', 'region': 'Northeast'},
    {'city_id': 7, 'city': 'San Antonio', 'state': 'TX', 'region': 'South'},
    {'city_id': 8, 'city': 'San Diego', 'state': 'CA', 'region': 'West'},
    {'city_id': 9, 'city': 'Dallas', 'state': 'TX', 'region': 'South'},
    {'city_id': 10, 'city': 'San Jose', 'state': 'CA', 'region': 'West'}
]

CITY_LIST = [c['city'] for c in CITY_MAPPING]
CITY_ID_MAP = {c['city']: c['city_id'] for c in CITY_MAPPING}

CANCELLATION_REASON_MAPPING = [
    {'cancellation_reason_id': 1, 'cancellation_reason': 'Driver cancelled'},
    {'cancellation_reason_id': 2, 'cancellation_reason': 'Passenger cancelled'},
    {'cancellation_reason_id': 3, 'cancellation_reason': 'No show'},
    {'cancellation_reason_id': 4, 'cancellation_reason': None}  # Completed rides
]

CANCELLATION_REASON_ID_MAP = {c['cancellation_reason']: c['cancellation_reason_id'] for c in CANCELLATION_REASON_MAPPING}



def generate_uber_ride_confirmation():
    
    # Generate timestamps
    pickup_time = datetime.now() - timedelta(hours=random.randint(0, 10))
    duration_minutes = random.randint(5, 120)
    dropoff_time = pickup_time + timedelta(minutes=duration_minutes)
    booking_time = pickup_time - timedelta(minutes=random.randint(1, 10))

    # Select randomly from the generated data
    driver = random_driver()
    passenger = random_passenger()
    vehicle = random_vehicle()
    
    # Distance in miles
    distance_miles = round(random.uniform(0.5, 50), 2)
    
    # Pricing calculation
    VEHICLE_TYPE_MAPPING = {
    1: {
        "vehicle_type": "UberX",
        "base_rate": 2.5,
        "per_mile": 1.75,
        "per_minute": 0.35
    },
    2: {
        "vehicle_type": "UberXL",
        "base_rate": 3.5,
        "per_mile": 2.25,
        "per_minute": 0.45
    },
    3: {
        "vehicle_type": "UberPOOL",
        "base_rate": 2.0,
        "per_mile": 1.50,
        "per_minute": 0.30
    },
    4: {
        "vehicle_type": "Uber Comfort",
        "base_rate": 3.0,
        "per_mile": 2.00,
        "per_minute": 0.40
    },
    5: {
        "vehicle_type": "Uber Black",
        "base_rate": 5.0,
        "per_mile": 3.50,
        "per_minute": 0.60
    }}

    # Get pricing based on selected vehicle type
    vehicle_type = VEHICLE_TYPE_MAPPING[int(vehicle.vehicle_type_id)]
    base_fare = vehicle_type["base_rate"]
    per_mile_rate = vehicle_type["per_mile"]
    per_minute_rate = vehicle_type["per_minute"]
    surge_multiplier = round(random.uniform(1.0, 2.5),2)
    distance_fare = round(distance_miles * per_mile_rate, 2)
    time_fare = round(duration_minutes * per_minute_rate, 2 )
    subtotal = round(( base_fare + distance_fare + time_fare ) * surge_multiplier, 2)
    tip = round(random.choice([0, 0, 0, 1, 2, 3, 5, random.uniform(1, 20)]), 2)
    total_fare = round(subtotal + tip, 2)
    
    # Location details
    pickup_address = fake.address().replace('\n', ', ')
    dropoff_address = fake.address().replace('\n', ', ')
    
    # Get cities and their IDs
    pickup_city = random.choice(CITY_LIST)
    dropoff_city = random.choice(CITY_LIST)
    pickup_city_id = CITY_ID_MAP[pickup_city]
    dropoff_city_id = CITY_ID_MAP[dropoff_city]
    

    # Get payment method and its ID
    payment_method = random.choice(PAYMENT_METHODS_LIST)
    payment_method_id = PAYMENT_METHOD_ID_MAP[payment_method]

    # rating
    raw_rating = driver["driver_rating"] + random.uniform(-0.5, 0.5)
    rating = max(1, min(5, round(raw_rating)))

    # Determine cancellation status
    is_cancelled = random.random() < 0.3 # ~30 % of rides are cancelled
    cancellation_reason = None
    cancellation_reason_id = 4  # Default: None (completed)
    if is_cancelled:
        cancellation_reason = random.choice(['Driver cancelled', 'Passenger cancelled', 'No show'])
        cancellation_reason_id = CANCELLATION_REASON_ID_MAP[cancellation_reason]
        distance_miles = None
        duration_minutes = None
        base_fare = None
        distance_fare = None
        time_fare = None
        surge_multiplier = None
        subtotal = None
        tip = None
        total_fare = None
        rating = None
        dropoff_city_id = None
        dropoff_address = None

    
    # Ride confirmation
    ride_confirmation = {
        # Keys/Identifiers
        'ride_id': str(uuid.uuid4()),
        'confirmation_number': fake.bothify('??#-####-??##'),
        'passenger_id': passenger.passenger_id,
        'driver_id': driver.driver_id,
        'vehicle_id': vehicle.vehicle_id,
        'pickup_location_id': str(uuid.uuid4()),
        'dropoff_location_id': str(uuid.uuid4()) if not is_cancelled else None,
        
        # Foreign Keys to Mapping Tables
        'vehicle_type_id': vehicle.vehicle_type_id,
        'vehicle_make_id': vehicle.vehicle_make_id,
        'payment_method_id': payment_method_id,
        'ride_status_id': 1 if not is_cancelled else 2,
        'pickup_city_id': pickup_city_id,
        'dropoff_city_id': dropoff_city_id,
        'cancellation_reason_id': cancellation_reason_id,
        
        # Passenger Information
        'passenger_name': passenger.passenger_name,
        'passenger_email': passenger.passenger_email,
        'passenger_phone': passenger.passenger_phone,
        
        # Driver Information
        'driver_name': driver.driver_name,
        'driver_phone': driver.driver_phone,
        'driver_license': driver.driver_license,
        'driver_rating': driver.driver_rating,
        
        # Vehicle Information
        'vehicle_model': vehicle.vehicle_model,
        'vehicle_color': vehicle.vehicle_color,
        'license_plate': vehicle.license_plate,
        
        # Pickup & Dropoff Locations
        'pickup_address': pickup_address,
        'pickup_latitude': round(random.uniform(-90, 90), 6),
        'pickup_longitude': round(random.uniform(-180, 180), 6),
        'dropoff_address': dropoff_address,
        'dropoff_latitude': round(random.uniform(-90, 90), 6) if not is_cancelled else None,
        'dropoff_longitude': round(random.uniform(-180, 180), 6) if not is_cancelled else None,
        
        # Ride Details - Measures
        'distance_miles': distance_miles,
        'duration_minutes': duration_minutes,
        'booking_timestamp': booking_time.isoformat(),
        'pickup_timestamp': pickup_time.isoformat(),
        'dropoff_timestamp': dropoff_time.isoformat() if not is_cancelled else None,
        
        # Pricing - Measures
        'base_fare': base_fare,
        'distance_fare': distance_fare,
        'time_fare': time_fare,
        'surge_multiplier': surge_multiplier,
        'subtotal': subtotal,
        'tip_amount': tip,
        'total_fare': total_fare,
        
        'rating': rating
    }
    
    return ride_confirmation
