# Purchaser Lambda

Executes queued Savings Plan purchases from SQS and sends consolidated purchase summaries.

## Overview

Second component in the automation workflow. Runs on schedule (default: 10th of month) to process purchase intents queued by the [Scheduler Lambda](../scheduler/README.md), execute purchases, and send summary emails.

## Workflow

1. Receive all messages from SQS queue
2. Drop extra copies of an intent, and intents of older scheduler runs
3. Get current coverage (excluding expiring plans)
4. For each message:
   - Execute purchase via CreateSavingsPlan API
   - Delete message on success
5. Send aggregated email with all results
6. Handle errors with immediate notification

## Key Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `QUEUE_URL` | — | SQS queue URL (required) |
| `SNS_TOPIC_ARN` | — | SNS topic ARN (required) |
| `RENEWAL_WINDOW_DAYS` | `7` | Days before expiry to exclude |
| `MANAGEMENT_ACCOUNT_ROLE_ARN` | — | Cross-account role ARN |

See [main README](../../README.md#configuration-variables) for complete variable reference.

## Idempotency

Purchases use AWS's `clientToken` parameter for idempotency. Safe to retry failed executions without risk of duplicate purchases.

## Overlapping Runs

The purchaser reads until the queue holds no other messages. If some are still in flight or delayed after a minute, it fails without purchasing anything and AWS retries the run. This is best effort, because SQS message counts are approximate.

Each scheduler run covers the whole need, so only the intents with the newest `run_id` are purchased. Older ones, and intents without a `run_id` next to stamped ones, are deleted and listed as skipped in the summary.

## Testing

```bash
aws lambda invoke \
  --function-name sp-autopilot-purchaser \
  --payload '{}' \
  output.json
```

If queue is empty, Lambda exits silently (no email sent).

## Related Components

- [Scheduler Lambda](../scheduler/README.md) — Queues purchase intents
- [Reporter Lambda](../reporter/README.md) — Generates coverage reports
- [Main README](../../README.md) — Complete documentation
