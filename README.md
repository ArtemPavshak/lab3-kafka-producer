# Laboratory Work 3: Producer with Kafka

Python producer reads Divvy trips from a CSV file and publishes every record to two Kafka topics: `Topic1` and `Topic2`.

## Stack

- Python producer
- Zookeeper
- Kafka broker 1
- Kafka broker 2
- Kafka UI

## Project Structure

```text
.
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── producer.py
├── README.md
└── data/
    └── .gitkeep
```

## CSV Input

By default, `docker-compose.yml` mounts the file:

```text
D:/Downloads/Divvy_Trips_2019_Q4.csv
```

inside the producer container as:

```text
/app/data/Divvy_Trips_2019_Q4.csv
```

If your CSV is in another location, update the producer volume in `docker-compose.yml`.

## Run

Start the whole lab environment:

```bash
docker compose up --build
```

Kafka UI will be available at:

```text
http://localhost:8080
```

Open Kafka UI, choose the `local-kafka` cluster, and inspect:

- `Topic1`
- `Topic2`

Both topics should receive the same messages from the producer.

For a clean repeated run after stopping containers, use:

```bash
docker compose down --volumes --remove-orphans
docker compose up --build
```

## Useful Producer Settings

The producer can be configured with environment variables in `docker-compose.yml`:

| Variable | Default | Description |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `broker1:19092,broker2:19093` | Kafka bootstrap servers visible inside Docker |
| `KAFKA_TOPICS` | `Topic1,Topic2` | Topics that receive every CSV record |
| `CSV_PATH` | `/app/data/Divvy_Trips_2019_Q4.csv` | Path to the CSV file inside the container |
| `PRODUCER_CLIENT_ID` | `divvy-trips-producer` | Kafka producer client id |
| `SEND_DELAY_SECONDS` | `0` | Optional delay between messages |
| `MAX_RECORDS` | empty | Optional limit for demo/testing |
| `PRODUCER_FLUSH_EVERY` | `1000` | Flush interval by message count |

Example: send only 100 records while testing:

```bash
docker compose run --rm -e MAX_RECORDS=100 producer
```

## Message Format

Every Kafka message is JSON. The Kafka key is `trip_id`.

Example shape:

```json
{
  "source": "Divvy_Trips_2019_Q4.csv",
  "event_type": "divvy_trip",
  "published_at": "2026-05-03T10:00:00.000000+00:00",
  "record_number": 1,
  "trip": {
    "trip_id": "25223640",
    "start_time": "2019-10-01 00:01:39",
    "end_time": "2019-10-01 00:17:20",
    "bikeid": "2215",
    "tripduration": "940.0",
    "from_station_id": "20",
    "from_station_name": "Sheffield Ave & Kingsbury St",
    "to_station_id": "309",
    "to_station_name": "Leavitt St & Armitage Ave",
    "usertype": "Subscriber",
    "gender": "Male",
    "birthyear": "1987"
  }
}
```

## Git

Initialize and commit locally:

```bash
git init
git add .
git commit -m "Add Kafka producer lab"
```

Push to your remote repository after creating it:

```bash
git remote add origin <your-repository-url>
git branch -M main
git push -u origin main
```

Then attach the remote repository link in Moodle.
