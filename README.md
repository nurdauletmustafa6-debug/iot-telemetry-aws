# Real-Time IoT Telemetry Stream Processing on AWS

A serverless system that receives sensor telemetry as a continuous stream, checks every reading against the limits configured for its device, stores the data, and emails the operator as soon as something goes wrong. A web dashboard shows the live state of all sensors and lets an administrator manage them.

Cloud Computing session project · Mustafa Nurdaulet, Qusaiyn Rakhim, Akbura Bauyrzhan · group IT1-2401 BDA

![Dashboard](docs/screenshots/site_public.jpg)

## Architecture

![Architecture](docs/architecture.png)

| Service | Resource | Role |
|---|---|---|
| Amazon EventBridge | `iot-simulator-every-minute` | Starts the simulator once a minute |
| AWS Lambda | `iot-simulator` | Simulates sensors: a reading per active sensor every 5 s, sent to SQS and archived to S3 |
| Amazon SQS | `iot-telemetry` | Buffer between producers and the processor; keeps messages while processing is paused |
| AWS Lambda | `iot-processor` | Checks thresholds, stores readings, opens incidents, publishes alerts |
| Amazon DynamoDB | `iot-telemetry-data`, `iot-devices` | Readings (24-hour TTL) and incidents; sensor settings and state |
| Amazon SNS | `iot-alerts` | Sends alert emails |
| Amazon S3 | `iot-telemetry-archive-<account>` | Raw readings as JSON Lines, partitioned by date and hour |
| AWS Lambda + Function URL | `iot-web` | Dashboard page and REST API |

## Features

- Live dashboard refreshed every 3 seconds: sensors online, open incidents, queue size, temperature chart with anomalies marked
- Administrator mode protected by a password: add, pause and delete sensors, edit thresholds inline
- Demo buttons: **Overheat** and **Drain battery** force an abnormal reading to test the alert path
- Incident log with acknowledgement; one email per new problem, no flooding
- Per-sensor history for 15 minutes to 24 hours (temperature, humidity, battery) and CSV export
- Switches to stop and restart the sensor stream and the processing; messages wait in SQS while processing is stopped

## Repository layout

```
src/lambda_sim.py         simulator Lambda (data producer)
src/lambda_processor.py   processor Lambda (thresholds, incidents, alerts)
src/lambda_web.py         web Lambda (dashboard + REST API)
src/index.html            dashboard page
scripts/deploy.sh         creates every resource from scratch
scripts/cleanup.sh        deletes every resource
docs/                     architecture diagram and screenshots
```

## Deploy

Open AWS CloudShell, upload or clone this repository and run:

```bash
ADMIN_PASSWORD='choose-a-password' EMAIL='you@example.com' bash scripts/deploy.sh
```

The script prints the dashboard address at the end. Confirm the subscription email from AWS to receive alerts. `EMAIL` is optional. If your account cannot create IAM roles, add `ROLE_ARN=arn:aws:iam::<account-id>:role/LabRole`.

To stop all costs, stop the sensor stream on the dashboard, or delete everything:

```bash
bash scripts/cleanup.sh
```

## REST API

| Method and path | Access | Purpose |
|---|---|---|
| `GET /api` | public | Latest readings, sensors, incidents, system state |
| `GET /api/history?device=&minutes=` | public | History of one sensor |
| `GET /api/export?device=&minutes=` | public | CSV export |
| `POST /api/login` | admin | Check the password |
| `POST /api/devices` | admin | Add a sensor |
| `PATCH /api/devices/{id}` | admin | Pause/start, change thresholds, trigger a demo anomaly |
| `DELETE /api/devices/{id}` | admin | Delete a sensor |
| `PATCH /api/incidents/{ts}/{id}` | admin | Acknowledge an incident |
| `POST /api/system` | admin | Enable or disable the stream and the processing |

Admin requests send the password in the `x-admin-key` header.

## Screenshots

| Overheat detected | Sensor history |
|---|---|
| ![Anomaly](docs/screenshots/site_anomaly.jpg) | ![History](docs/screenshots/site_history.jpg) |
| **Processing stopped: messages wait in SQS** | **Processing resumed: queue drained** |
| ![Stopped](docs/screenshots/site_stopped.jpg) | ![Resumed](docs/screenshots/site_resumed.jpg) |

More screenshots of the AWS console are in [docs/screenshots](docs/screenshots).

## Notes

The original design used Amazon Kinesis Data Streams; the account could not create a stream (`SubscriptionRequiredException`), so the buffer was implemented with Amazon SQS. To connect real devices, replace the simulator with AWS IoT Core and forward its MQTT messages to the same SQS queue.
