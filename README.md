# Event-driven orders application on AWS

An order pipeline where each step is decoupled by queues and events, so a slow or failing step never loses an order. Built with AWS SAM and deployed from GitHub Actions with OIDC.

## Architecture

![Architecture diagram](docs/architecture.png)

*Diagram generated as code with the Python [diagrams](https://diagrams.mingrammer.com/) library.*

## How an order flows

1. **API Gateway accepts the order** (Cognito-authenticated), validates it, writes it straight to an SQS queue and returns `202 Accepted` with an order ID. The client never waits for processing.
2. **create-order Lambda** reads batches from the queue, saves each order and publishes an `OrderCreated` event to a custom EventBridge bus.
3. **EventBridge rules fan the event out** to a fulfilment queue, an SNS email notification and a log group that records every event.
4. **fulfil-order Lambda** reads the fulfilment queue and records the fulfilment.

## Design decisions

- **Idempotent processing.** SQS can deliver a message more than once, so create-order tracks each order on a progress table (`IN_PROGRESS → ORDER_SAVED → COMPLETED`) using conditional writes. A retried message resumes from the missing step instead of creating a duplicate order or a duplicate event.
- **Lock timing is deliberate.** The claim lasts 30 seconds: longer than the Lambda timeout (10 s), shorter than the queue's visibility timeout (60 s), so a crashed invocation's lock always expires before SQS retries.
- **Dead-letter queues on both queues**, so poison messages are isolated rather than retried forever.
- **Operations built in.** 10 CloudWatch alarms (DLQ depth, queue backlog, Lambda errors, failed rule invocations and failed notifications) email an alerts topic, plus a dashboard.
- **No stored AWS keys.** GitHub Actions deploys through an OIDC role (`infra/github-oidc-role.yaml`).

## Deploy

Pushing to `main` runs `.github/workflows/deploy.yml`. To deploy by hand:

```bash
sam build
sam deploy --parameter-overrides NotificationEmail=you@example.com
```

Confirm the SNS subscription emails to receive notifications and alarms. Sample events for local testing are in `events/`.

## Clean up

```bash
sam delete
```
