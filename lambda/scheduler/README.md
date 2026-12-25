# Scheduler Lambda

Analyzes AWS Savings Plans usage and queues purchase intents based on coverage gaps and AWS recommendations.

## Overview

First component in the automation workflow. Runs on schedule (default: 1st of month) to analyze coverage, fetch AWS recommendations, and queue purchase intents for the [Purchaser Lambda](../purchaser/README.md).

## Workflow

1. Delete the queued intents of earlier runs
2. Calculate current coverage (excluding expiring plans)
3. Fetch AWS purchase recommendations
4. Calculate purchase need based on coverage gap
5. Apply split strategy (one_shot, fixed_step, or gap_split)
6. Split by term mix (Compute SP only)
7. Check that no other scheduler run queued intents and no purchase was made meanwhile
8. Queue purchase intents to SQS
9. Send notification email with results

## Key Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `QUEUE_URL` | — | SQS queue URL (required) |
| `SNS_TOPIC_ARN` | — | SNS topic ARN (required) |
| `COVERAGE_TARGET_PERCENT` | `90` | Target coverage % |
| `MAX_PURCHASE_PERCENT` | `10` | Max purchase limit |
| `MANAGEMENT_ACCOUNT_ROLE_ARN` | — | Cross-account role ARN |

See [main README](../../README.md#configuration-variables) for complete variable reference.

## Overlapping Runs

Only messages sent before the run started are deleted, so the intents of a concurrent scheduler run are never lost. The run fails without queuing anything if it finds newer messages, if a message can't be deleted, or if messages are still held by a purchaser (or delayed) after a minute. AWS retries failed scheduled runs twice.

This is best effort: SQS message counts are approximate, and two runs that check the queue at the same moment can still both queue intents. The purchaser only executes the intents with the newest `run_id`.

## Queue Message Format

```json
{
  "client_token": "scheduler-compute-THREE_YEAR-2024-01-01T08:00:00+00:00",
  "run_id": "2024-01-01T08:00:00.000000+00:00-1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed",
  "sp_type": "compute",
  "term": "THREE_YEAR",
  "hourly_commitment": 0.5,
  "payment_option": "ALL_UPFRONT",
  "queued_at": "2024-01-01T08:00:00+00:00"
}
```

## Testing

```bash
aws lambda invoke \
  --function-name sp-autopilot-scheduler \
  --payload '{}' \
  output.json
```

Verify purchase intents are queued to SQS and notification email is sent.

## Related Components

- [Purchaser Lambda](../purchaser/README.md) — Executes queued purchases
- [Reporter Lambda](../reporter/README.md) — Generates coverage reports
- [Main README](../../README.md) — Complete documentation
