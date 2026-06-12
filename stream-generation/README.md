# Uber Streaming Data Part

## data_csv_generation.py

Generate fake data for drivers, passengers, and vehicles. Instead of creating these information randomly each time, I created realistic dimension data to simulate the population and enable the analytics.

Each driver --> driver_id, driver_name, driver_phone, driver_license, driver_rating

Each passenger --> passenger_id, passenger_name, passenger_email, passenger_phone

Each vehicle --> vehicle_id, vehicle_make_id, vehicle_type_id, vehicle_model, vehicle_color, license_plate


---

## data_ride_generation.py

First it gets random samples from drivers, passengers, and vehicles. Then it select some data randomly like addresses and cities. It calculates with logic the fees total amount based on the distance and vehicle type. 

It gets the final ride records with full fields similar to the fields structure in the batch data.

---

## eventhub_producer.py

It just makes the connection with Azure Event Hub from the producer side configuring the event hub name and connection string. It basically sends the events and closes the connection.

---

## event_simulator.py

It gets the full ride records and simulate the events. Basically we have 4 events ride_requested, driver_assigned, ride_started, ride_completed. Each event has the relevant fields from the full ride record. Simulating the real application and steps of the ride booking process.

---

## stream_rides.py

Ii finally streams the data to event hub. It deals with all previous final as a final step, creates the ride whole records, simulate the 4 events, and sent them to Event Hubs in sequence and repeat this process.

---

## connection_FatAPI.py & api.py

For a simple UI using FastAPI. The passenger simply books a ride and it sends the data to Event Hub.
