# Kafka Stock Market Simulator

A local Kafka-based stock market simulator that streams simulated price ticks for 7 stocks with two consumers — a live dashboard and a terminal feed.

## Architecture

```
producer.py  →  Kafka (Docker/K8s)  →  consumer_terminal.py   (plain feed)
                                    →  consumer_dashboard.py  (live table)
```

- **Producer** — publishes price ticks every second for AAPL, GOOGL, MSFT, AMZN, TSLA, META, NVDA using a random walk with per-stock volatility
- **Terminal consumer** — prints each tick as a row with color-coded change values
- **Dashboard consumer** — renders a live color-coded table that updates in place using `rich`
- Both consumers are in separate consumer groups so each receives every message independently

## Requirements

- Python 3.11+
- Docker
- Docker Desktop (with Kubernetes enabled for k8s mode)

## Running locally with Docker Compose

```bash
# 1. Start Kafka
docker-compose up -d

# 2. Create and activate virtual environment
python -m venv venv
venv\Scripts\activate      # Windows
source venv/bin/activate   # Mac/Linux

# 3. Install dependencies
pip install -r requirements.txt
```

Open 3 terminals (each with the venv activated):

```bash
python producer.py             # Terminal 1
python consumer_terminal.py    # Terminal 2
python consumer_dashboard.py   # Terminal 3
```

```bash
# Tear down
docker-compose down
```

## Running on Kubernetes

Enable Kubernetes in Docker Desktop, then:

```bash
# Build the image
docker build -t stockmarket:latest .

# Deploy
kubectl apply -f k8s/kafka.yaml
kubectl apply -f k8s/producer.yaml
kubectl apply -f k8s/consumer-terminal.yaml
kubectl apply -f k8s/consumer-dashboard.yaml

# Watch logs
kubectl logs -f deployment/producer
kubectl logs -f deployment/consumer-terminal
kubectl logs -f deployment/consumer-dashboard

# Tear down
kubectl delete -f k8s/
```

## Project structure

```
├── docker-compose.yml          # Local Kafka (no Zookeeper, KRaft mode)
├── Dockerfile                  # Image for producer and consumers
├── producer.py                 # Simulates and publishes stock price ticks
├── consumer_terminal.py        # Prints ticks to terminal
├── consumer_dashboard.py       # Live rich table dashboard
├── requirements.txt
└── k8s/
    ├── kafka.yaml              # Kafka StatefulSet + headless Service
    ├── producer.yaml           # Producer Deployment
    ├── consumer-terminal.yaml  # Terminal consumer Deployment
    └── consumer-dashboard.yaml # Dashboard consumer Deployment
```

## Stack

| Component | Technology |
|-----------|------------|
| Message broker | Apache Kafka 3.7 (KRaft, no Zookeeper) |
| Kafka client | kafka-python-ng |
| Dashboard | rich |
| Container runtime | Docker Compose / Kubernetes |

---

## Learning checklist

### Kafka
- [ ] Understand what a topic is and how messages flow through it
- [ ] Understand the difference between a producer and a consumer
- [ ] Understand consumer groups — why two consumers in different groups both receive every message
- [ ] Understand offsets — how Kafka tracks where each consumer group is up to
- [ ] Learn about partitions — how Kafka splits a topic to enable parallelism
- [ ] Understand KRaft mode and why it replaced Zookeeper

### Docker
- [ ] Understand the difference between an image and a container
- [ ] Write and understand a Dockerfile
- [ ] Understand docker-compose and when to use it vs plain Docker
- [ ] Understand Docker volumes — persistent storage that survives container restarts

### Kubernetes
- [ ] Understand what a Pod is and how it wraps a container
- [ ] Understand Deployments — managing stateless pods with self-healing
- [ ] Understand StatefulSets — stable pod identity and ordered startup
- [ ] Understand Services — stable DNS names for pods
- [ ] Understand the difference between a headless Service and a regular Service
- [ ] Learn kubectl basics — apply, delete, get, logs, describe
- [ ] Learn ConfigMaps and Secrets — better way to manage environment variables
- [ ] Learn Helm — package manager for Kubernetes apps

### Software design
- [ ] Understand the pub/sub pattern and how it decouples services
- [ ] Understand 12-factor app principles — especially config via environment variables
- [ ] Understand stateless vs stateful services and why the distinction matters
