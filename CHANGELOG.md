# Changelog

## [6.1.1](https://github.com/roadrunner-server/amqp1/compare/v6.1.0...v6.1.1) (2026-12-29)


### Miscellaneous Chores

* **deps:** update events and endure ([aa993c9](https://github.com/roadrunner-server/amqp1/commit/aa993c98688871d6f2747b7730d5521c4979b4361bc26c6375a7518ba620c973))

## 6.1.0 (2026-12-15)

### 🎯 Core

- ✨ The **AMQP 1.0 Jobs driver** (`amqp1`) works with Apache ActiveMQ Artemis and RabbitMQ 4.x. The existing `amqp` driver handles AMQP 0.9.1. See [PR #1](https://github.com/roadrunner-server/amqp1/pull/1) and [RoadRunner #1990](https://github.com/roadrunner-server/roadrunner/issues/1990).
- ✨ Use **named connections** to share a broker across pipelines. Configure a broker under `amqp1`. Set `driver: amqp1` and select the connection with `config.connection`. Use a shared `address` or set separate sender and receiver addresses. See the [configuration examples](https://github.com/roadrunner-server/amqp1#configuration-examples).
- ✨ Workers can **acknowledge, reject or requeue jobs**. The driver restores AMQP links when it reconnects to the broker.
- 📦 The **Go dependencies** include `Azure/go-amqp` `v1.7.0`, `api-plugins/v6` `v6.0.0` and OpenTelemetry `v1.48.0`.
