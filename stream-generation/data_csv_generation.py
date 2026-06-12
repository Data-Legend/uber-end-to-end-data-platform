import pandas as pd
import uuid
import random
from faker import Faker

fake = Faker()


# Drivers
def generate_drivers(n=3000):
    drivers = []
    for _ in range(n):
        drivers.append({
            "driver_id": str(uuid.uuid4()),
            "driver_name": fake.name(),
            "driver_phone": fake.phone_number(),
            # "driver_license": fake.bothify("??-#######").upper(),
            "driver_license": f"{fake.lexify('??')}-{fake.lexify('???').upper()}-{fake.numerify('#######')}",
            "driver_rating": round(random.uniform(3.5, 5.0), 2)
        })
    return pd.DataFrame(drivers)


# Passengers
def generate_passengers(n=10000):
    passengers = []
    for _ in range(n):
        passengers.append({
            "passenger_id": str(uuid.uuid4()),
            "passenger_name": fake.name(),
            "passenger_email": fake.email(),
            "passenger_phone": fake.phone_number()
        })
    return pd.DataFrame(passengers)

# Vehicles
VEHICLE_TYPES = [
    {"vehicle_type_id": 1,"vehicle_type": "UberX", "base_rate": 2.5, "per_mile": 1.75, "per_minute": 0.35},
    {"vehicle_type_id": 2, "vehicle_type": "UberXL", "base_rate": 3.5, "per_mile": 2.25, "per_minute": 0.45},
    {"vehicle_type_id": 3, "vehicle_type": "UberPOOL", "base_rate": 2.0, "per_mile": 1.5, "per_minute": 0.3},
    {"vehicle_type_id": 4, "vehicle_type": "Uber Comfort", "base_rate": 3.0, "per_mile": 2.0, "per_minute": 0.4},
    {"vehicle_type_id": 5, "vehicle_type": "Uber Black", "base_rate": 5.0, "per_mile": 3.5, "per_minute": 0.6}]

MAKE_MODELS = {
    "Toyota": ["Camry", "Corolla", "RAV4", "Prius", "Highlander"],
    "Honda": ["Civic", "Accord", "CR-V", "HR-V", "Pilot"],
    "Ford": ["Fusion", "Escape", "Explorer", "Mustang Mach-E", "Edge"],
    "Chevrolet": ["Malibu", "Equinox", "Tahoe", "Suburban", "Silverado"],
    "Nissan": ["Altima", "Sentra", "Rogue", "Maxima", "Pathfinder"],
    "BMW": ["3 Series", "5 Series", "X3", "X5", "7 Series"],
    "Mercedes": ["C-Class", "E-Class", "GLC", "S-Class", "GLE"]
    }
# Realistic Models Per Make

VEHICLE_MAKES = [
    {'vehicle_make_id': 1, 'vehicle_make': 'Toyota'},
    {'vehicle_make_id': 2, 'vehicle_make': 'Honda'},
    {'vehicle_make_id': 3, 'vehicle_make': 'Ford'},
    {'vehicle_make_id': 4, 'vehicle_make': 'Chevrolet'},
    {'vehicle_make_id': 5, 'vehicle_make': 'Nissan'},
    {'vehicle_make_id': 6, 'vehicle_make': 'BMW'},
    {'vehicle_make_id': 7, 'vehicle_make': 'Mercedes'}]
# Define vehicle makes with IDs based on dimension table

def generate_vehicles(n=2000):
    colors = ["Black", "White", "Silver", "Gray", "Red", "Blue", "Dark Blue", "Pearl White", "Midnight Black", "Glacier White", "Deep Red"]
    vehicles = []
    for _ in range(n):
        selected_vehicle = random.choice(VEHICLE_MAKES)
        selected_type = random.choice(VEHICLE_TYPES)
        vehicle_make_id = selected_vehicle["vehicle_make_id"]
        vehicle_make = selected_vehicle["vehicle_make"]
        vehicle_model = random.choice(MAKE_MODELS[vehicle_make])
        vehicles.append({
            "vehicle_id": str(uuid.uuid4()),
            "vehicle_make_id": vehicle_make_id,
            "vehicle_type_id":selected_type["vehicle_type_id"],
            "vehicle_model": vehicle_model,
            "vehicle_color":random.choice(colors),
            "license_plate":fake.bothify("???-####")
        })
    return pd.DataFrame(vehicles)



if __name__ == "__main__":

    generate_drivers().to_csv("drivers.csv", index=False)
    generate_passengers().to_csv("passengers.csv", index=False)
    generate_vehicles().to_csv("vehicles.csv", index=False)

    print("Data generated.")