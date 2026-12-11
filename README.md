# RoadRunner AMQP 1.0 Jobs Driver

This plugin provides an OASIS AMQP 1.0 driver (`amqp1`) for the RoadRunner `jobs` plugin. It uses direct OASIS AMQP 1.0 links and works with brokers like Apache ActiveMQ Artemis, RabbitMQ 4.x, and Azure Service Bus.

Docs: [Queues and Jobs Overview](https://docs.roadrunner.dev/queues-and-jobs/overview-queues)

## Configuration Examples

### Apache ActiveMQ Artemis

```yaml
amqp1:
  artemis:
    addr: "amqp://artemis:artemis@127.0.0.1:5672"

jobs:
  consume: ["tasks"]
  pipelines:
    tasks:
      driver: amqp1
      config:
        connection: artemis
        address: "tasks"
        priority: 10
        prefetch: 10
```

### RabbitMQ 4.x (Native AMQP 1.0)

RabbitMQ 4.x uses Address Format v2 (`/queues/<name>` or `/exchanges/<exchange>/<routing-key>`) and requires queues and exchanges to exist before link attachment.

```yaml
amqp1:
  rabbitmq:
    addr: "amqp://guest:guest@127.0.0.1:5672"
    hostname: "vhost:/"

jobs:
  consume: ["tasks"]
  pipelines:
    tasks:
      driver: amqp1
      config:
        connection: rabbitmq
        priority: 10
        prefetch: 10
        sender:
          address: "/exchanges/app/tasks"
        receiver:
          address: "/queues/tasks"
```
