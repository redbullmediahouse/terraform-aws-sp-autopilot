"""
Integration tests for Purchaser Lambda.

Tests verify all required behaviors:
1. Empty queue exits silently
2. Valid purchases execute correctly
3. Messages deleted appropriately
4. Emails sent correctly
5. Input validation rejects malformed messages
6. API errors are handled properly
"""

import json
import os
import sys
from unittest.mock import Mock, patch

import pytest
from botocore.exceptions import ClientError


# Add lambda directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from datetime import UTC

import handler

from shared.queue_adapter import QueueBusyError


SP_TYPE_MAP = {
    "compute": ("ComputeSavingsPlans", "offering-compute"),
    "database": ("DatabaseSavingsPlans", "offering-database"),
    "sagemaker": ("SageMakerSavingsPlans", "offering-sagemaker"),
}

TERM_MAP = {
    "ONE_YEAR": 31536000,
    "THREE_YEAR": 94608000,
}


def _purchase_intent(
    sp_type="compute",
    commitment="1.50",
    term="THREE_YEAR",
    payment_option="NO_UPFRONT",
    **extra,
):
    """Build a purchase intent in the format the scheduler sends to SQS (purchaser-ready)."""
    sp_filter, offering_id = SP_TYPE_MAP[sp_type]
    return {
        "client_token": f"test-{sp_type}-token",
        "offering": {
            "id": offering_id,
            "plan_type": sp_type.capitalize(),
            "product_types": ["Fargate"] if sp_type == "compute" else ["RDS"],
            "description": f"3 year No Upfront {sp_type.capitalize()} Savings Plan",
            "payment_option": "No Upfront",
            "duration_seconds": TERM_MAP[term],
            "usage_type": f"{sp_type.capitalize()}SP:3yrNoUpfront",
        },
        "sp_type": sp_filter,
        "term_seconds": TERM_MAP[term],
        "commitment": commitment,
        "payment_option": payment_option,
        **extra,
    }


@pytest.fixture
def mock_env_vars(monkeypatch):
    """Set up environment variables for testing."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/test-queue")
    monkeypatch.setenv("SNS_TOPIC_ARN", "arn:aws:sns:us-east-1:123456789012:test-topic")
    monkeypatch.setenv("RENEWAL_WINDOW_DAYS", "7")


@pytest.fixture
def mock_clients():
    """Create mock AWS clients."""
    with patch("shared.handler_utils.initialize_clients") as mock_init:
        mock_sqs = Mock()
        mock_sqs.get_queue_attributes.return_value = {
            "Attributes": {
                "ApproximateNumberOfMessages": "0",
                "ApproximateNumberOfMessagesNotVisible": "0",
                "ApproximateNumberOfMessagesDelayed": "0",
            }
        }
        mock_sns = Mock()
        mock_ce = Mock()
        mock_sp = Mock()
        mock_sp.describe_savings_plans.return_value = {"savingsPlans": []}

        mock_init.return_value = {
            "sqs": mock_sqs,
            "sns": mock_sns,
            "ce": mock_ce,
            "savingsplans": mock_sp,
        }

        yield {
            "sqs": mock_sqs,
            "sns": mock_sns,
            "ce": mock_ce,
            "savingsplans": mock_sp,
        }


def test_empty_queue(mock_env_vars, mock_clients):
    """Empty queue should exit silently without error or email."""
    # Mock empty queue
    mock_clients["sqs"].receive_message.return_value = {}

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert "No purchases to process" in response["body"]
    assert not mock_clients["sns"].publish.called, (
        "SNS publish should NOT be called for empty queue"
    )


def test_purchaser_reads_multiple_sqs_batches(mock_env_vars, mock_clients):
    intents = [_purchase_intent(client_token=f"token-{i}") for i in range(12)]
    messages = [
        {"MessageId": str(i), "ReceiptHandle": str(i), "Body": json.dumps(intent)}
        for i, intent in enumerate(intents)
    ]
    mock_clients["sqs"].receive_message.side_effect = [
        {"Messages": messages[:10]},
        {"Messages": messages[10:]},
        {},
        {},
    ]
    mock_clients["ce"].get_savings_plans_coverage.return_value = {"SavingsPlansCoverages": []}
    mock_clients["savingsplans"].create_savings_plan.return_value = {"savingsPlanId": "sp-123"}
    response = handler.handler({}, {})
    assert json.loads(response["body"])["purchases_executed"] == 12
    assert mock_clients["savingsplans"].create_savings_plan.call_count == 12


def test_local_queue_reads_more_than_one_batch(monkeypatch, tmp_path):
    monkeypatch.setenv("LOCAL_MODE", "true")
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path))
    queue = tmp_path / "queue"
    queue.mkdir()
    for i in range(12):
        (queue / f"{i}.json").write_text(json.dumps({"client_token": str(i)}))
    assert len(handler._receive_messages(Mock(), "local")) == 12


def _purchased_tokens(mock_clients):
    calls = mock_clients["savingsplans"].create_savings_plan.call_args_list
    return [call.kwargs["clientToken"] for call in calls]


@pytest.fixture
def queue(mock_env_vars, mock_clients, fake_sqs, monkeypatch):
    """Simulated SQS queue, with purchases succeeding."""
    monkeypatch.setattr("handler.boto3.client", Mock())  # Sends the error notifications
    mock_clients["ce"].get_savings_plans_coverage.return_value = {"SavingsPlansCoverages": []}
    mock_clients["savingsplans"].create_savings_plan.return_value = {"savingsPlanId": "sp-123"}
    return fake_sqs


def test_purchaser_drains_messages_an_empty_receive_misses(mock_clients, queue):
    tokens = [f"token-{i}" for i in range(14)]
    for token in tokens[:12]:
        queue.put(_purchase_intent(client_token=token))
    queue.put(_purchase_intent(client_token=tokens[12]), delayed_for=10)
    queue.put(_purchase_intent(client_token=tokens[13]), hidden_for=40)
    queue.empty_receives = 1

    handler.handler({}, None)

    assert sorted(_purchased_tokens(mock_clients)) == sorted(tokens)
    assert queue.messages == {}


def test_purchaser_polls_again_when_counts_lag_behind(mock_clients, queue):
    """SQS updates its message counts with a delay, so a zero isn't trusted after one receive."""
    counts = mock_clients["sqs"].get_queue_attributes
    counts.side_effect = None
    queue.put(_purchase_intent(client_token="token"))
    queue.empty_receives = 1

    handler.handler({}, None)

    assert _purchased_tokens(mock_clients) == ["token"]


@pytest.mark.parametrize("visible_intents", [0, 1])
def test_purchaser_fails_without_buying_when_messages_stay_in_flight(
    mock_clients, queue, visible_intents
):
    """An incomplete view isn't an empty queue: failing makes Lambda retry the run."""
    queue.put(_purchase_intent(client_token="held"), hidden_for=300)
    for i in range(visible_intents):
        queue.put(_purchase_intent(client_token=f"visible-{i}"))
    context = Mock(get_remaining_time_in_millis=lambda: 80_000)

    with pytest.raises(QueueBusyError):
        handler.handler({}, context)

    assert _purchased_tokens(mock_clients) == []
    assert len(queue.messages) == 1 + visible_intents
    assert queue.now <= 22, "should wait for at most a quarter of the remaining time"


def test_redelivered_message_is_bought_once_and_deleted(mock_clients, queue):
    redelivered = queue.put(_purchase_intent(client_token="redelivered"))
    queue.put(_purchase_intent(client_token="late"), delayed_for=6)
    queue.at(2, lambda: queue.messages[redelivered].update(visible_at=queue.now))

    handler.handler({}, None)

    assert _purchased_tokens(mock_clients) == ["redelivered", "late"]
    assert queue.messages == {}, "the latest receipt handle must be used to delete"


def test_intent_queued_twice_is_bought_once(mock_clients, queue):
    intent = _purchase_intent(client_token="token")
    queue.put(intent, message_id="first")
    queue.put(intent, message_id="copy")

    handler.handler({}, None)

    assert _purchased_tokens(mock_clients) == ["token"]
    assert queue.messages == {}


def test_only_newest_scheduler_run_is_bought(mock_clients, queue):
    queue.put(_purchase_intent(client_token="new-1", run_id="2026-01-01T08:05:00.000000+00:00-a"))
    queue.put(_purchase_intent(client_token="old", run_id="2026-01-01T08:00:00.000000+00:00-b"))
    queue.put(_purchase_intent(client_token="unstamped"))
    queue.put(_purchase_intent(client_token="new-2", run_id="2026-01-01T08:05:00.000000+00:00-a"))

    response = handler.handler({}, None)

    assert _purchased_tokens(mock_clients) == ["new-1", "new-2"]
    assert queue.messages == {}
    assert json.loads(response["body"])["purchases_skipped"] == 2
    summary = mock_clients["sns"].publish.call_args.kwargs["Message"]
    assert summary.count("Superseded by a newer scheduler run") == 2


def test_nothing_is_bought_when_superseded_intent_cannot_be_deleted(mock_clients, queue):
    queue.put(_purchase_intent(client_token="new", run_id="2"))
    queue.put(_purchase_intent(client_token="old", run_id="1"))
    mock_clients["sqs"].delete_message.side_effect = ClientError(
        {"Error": {"Code": "ServiceUnavailable", "Message": "delete failed"}}, "DeleteMessage"
    )

    with pytest.raises(ClientError):
        handler.handler({}, None)

    assert _purchased_tokens(mock_clients) == []
    assert len(queue.messages) == 2


def test_malformed_message_does_not_block_valid_ones(mock_clients, queue, monkeypatch):
    monkeypatch.setenv("SPIKE_GUARD_ENABLED", "true")
    malformed = queue.put("not json")
    queue.put(_purchase_intent(client_token="valid"))

    handler.handler({}, None)

    assert _purchased_tokens(mock_clients) == ["valid"]
    assert list(queue.messages) == [malformed]
    assert "Failed Purchases: 1" in mock_clients["sns"].publish.call_args.kwargs["Message"]


def test_only_malformed_messages_are_reported(mock_clients, queue, monkeypatch):
    monkeypatch.setenv("SPIKE_GUARD_ENABLED", "true")
    malformed = queue.put("not json")

    handler.handler({}, None)

    assert list(queue.messages) == [malformed]
    assert "Failed Purchases: 1" in mock_clients["sns"].publish.call_args.kwargs["Message"]


def test_superseded_intents_are_reported_when_current_ones_are_blocked(
    mock_clients, queue, monkeypatch
):
    monkeypatch.setenv("PURCHASE_COOLDOWN_DAYS", "7")
    queue.put(_purchase_intent(client_token="new", run_id="2"))
    queue.put(_purchase_intent(client_token="old", run_id="1"))

    with patch(
        "shared.savings_plans_metrics.get_recent_purchase_sp_types", return_value={"compute"}
    ):
        handler.handler({}, None)

    assert _purchased_tokens(mock_clients) == []
    assert queue.messages == {}
    summary = mock_clients["sns"].publish.call_args.kwargs["Message"]
    assert "Superseded by a newer scheduler run" in summary


def test_valid_purchase_success(aws_mock_builder, mock_env_vars, mock_clients):
    """Valid Compute SP purchase should execute successfully."""
    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="1.50",
        term="THREE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-handle-123"}]
    }

    # Use real AWS response structure for coverage (low coverage, won't exceed cap)
    mock_clients["ce"].get_savings_plans_coverage.return_value = aws_mock_builder.coverage(
        coverage_percentage=50.0
    )

    # Mock no expiring plans - use real structure
    mock_clients[
        "savingsplans"
    ].describe_savings_plans.return_value = aws_mock_builder.describe_savings_plans(plans_count=0)

    # Mock successful purchase - use real structure
    mock_clients[
        "savingsplans"
    ].create_savings_plan.return_value = aws_mock_builder.create_savings_plan(
        savings_plan_id="sp-12345678"
    )

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert mock_clients["savingsplans"].create_savings_plan.called, (
        "CreateSavingsPlan should be called"
    )
    assert mock_clients["sqs"].delete_message.called, "Message should be deleted from queue"
    assert mock_clients["sns"].publish.called, "Summary email should be sent"

    # Verify CreateSavingsPlan parameters
    create_call = mock_clients["savingsplans"].create_savings_plan.call_args
    assert create_call[1]["savingsPlanOfferingId"] == "offering-compute"

    # Verify email content
    email_call = mock_clients["sns"].publish.call_args
    assert "sp-12345678" in email_call[1]["Message"]
    assert "Successful Purchases: 1" in email_call[1]["Message"]


def test_api_error_handling(mock_env_vars, mock_clients):
    """API error should send error email and raise exception."""
    with patch("boto3.client") as mock_boto_client:
        # Mock boto3.client call in error handler
        mock_boto_client.return_value = mock_clients["sns"]

        purchase_intent = _purchase_intent()

        mock_clients["sqs"].receive_message.return_value = {
            "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-error"}]
        }

        # Mock API error (happens before normalize is called)
        mock_clients["ce"].get_savings_plans_coverage.side_effect = ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Access denied"}},
            "GetSavingsPlansCoverage",
        )

        # Execute handler - should raise exception
        with pytest.raises(ClientError) as exc_info:
            handler.handler({}, {})

        # Verify
        assert "AccessDenied" in str(exc_info.value)
        assert mock_clients["sns"].publish.called, "Error email should be sent"

        # Verify error email content
        email_call = mock_clients["sns"].publish.call_args
        assert "Failed" in email_call[1]["Subject"]
        assert "Access denied" in email_call[1]["Message"]
        assert "CloudWatch Logs" in email_call[1]["Message"]


def test_database_sp_purchase(mock_env_vars, mock_clients):
    """Database Savings Plan purchase should execute successfully."""
    purchase_intent = _purchase_intent(
        sp_type="database",
        commitment="2.00",
        term="ONE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [
            {
                "Body": json.dumps(purchase_intent),
                "ReceiptHandle": "receipt-handle-db-123",
            }
        ]
    }

    # Mock current coverage (low database coverage, won't exceed cap)
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "60.0"},
                    },
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "DatabaseSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "45.0"},
                    },
                ]
            }
        ]
    }

    # Mock no expiring plans
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}

    # Mock successful purchase
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-db-12345678"
    }

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert mock_clients["savingsplans"].create_savings_plan.called, (
        "CreateSavingsPlan should be called for Database SP"
    )
    assert mock_clients["sqs"].delete_message.called, "Message should be deleted from queue"
    assert mock_clients["sns"].publish.called, "Summary email should be sent"

    # Verify CreateSavingsPlan parameters
    create_call = mock_clients["savingsplans"].create_savings_plan.call_args
    assert create_call[1]["savingsPlanOfferingId"] == "offering-database"

    # Verify email content
    email_call = mock_clients["sns"].publish.call_args
    assert "sp-db-12345678" in email_call[1]["Message"]
    assert "Successful Purchases: 1" in email_call[1]["Message"]


def test_validation_errors(mock_env_vars, mock_clients):
    """Invalid purchase intents should fail validation and not be deleted from queue."""
    # Test 1: Missing required fields (has offering but missing client_token)
    malformed_intent = {
        "offering": {"id": "sp-offering-bad", "plan_type": "Compute", "description": "test"},
        "commitment": "1.50",
        "sp_type": "ComputeSavingsPlans",
        "term_seconds": 94608000,
        "payment_option": "NO_UPFRONT",
    }

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(malformed_intent), "ReceiptHandle": "receipt-malformed"}]
    }

    # Mock current coverage
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "50.0"},
                    }
                ]
            }
        ]
    }

    # Mock no expiring plans
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}

    # Execute handler
    response = handler.handler({}, {})

    # Verify malformed message handling
    assert response["statusCode"] == 200
    assert not mock_clients["sqs"].delete_message.called, (
        "Malformed message should NOT be deleted (kept for retry)"
    )
    assert mock_clients["sns"].publish.called, "Summary email should be sent"

    # Verify email shows failed purchase
    email_call = mock_clients["sns"].publish.call_args
    assert "Failed Purchases: 1" in email_call[1]["Message"]
    assert "Validation error" in email_call[1]["Message"]

    # Reset mocks for second test
    mock_clients["sqs"].reset_mock()
    mock_clients["sns"].reset_mock()
    mock_clients["savingsplans"].reset_mock()
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}

    # Test 2: Invalid sp_type
    invalid_sp_type_intent = {
        "client_token": "test-token-invalid",
        "offering": {"id": "sp-offering-invalid", "plan_type": "Compute", "description": "test"},
        "commitment": "1.50",
        "sp_type": "InvalidSavingsPlans",  # Invalid type
        "term_seconds": 94608000,
        "payment_option": "NO_UPFRONT",
        "upfront_amount": None,
    }

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [
            {
                "Body": json.dumps(invalid_sp_type_intent),
                "ReceiptHandle": "receipt-invalid",
            }
        ]
    }

    # Execute handler
    response = handler.handler({}, {})

    # Verify invalid sp_type handling
    assert response["statusCode"] == 200
    assert not mock_clients["sqs"].delete_message.called, (
        "Invalid sp_type message should NOT be deleted"
    )
    assert mock_clients["sns"].publish.called, "Summary email should be sent"

    # Verify email shows validation error
    email_call = mock_clients["sns"].publish.call_args
    assert "Failed Purchases: 1" in email_call[1]["Message"]
    assert "Validation error" in email_call[1]["Message"]
    assert "sp_type" in email_call[1]["Message"].lower()


def test_upfront_payment_purchase(mock_env_vars, mock_clients):
    """Purchase with ALL_UPFRONT payment option should include upfront amount."""
    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="10.00",
        term="THREE_YEAR",
        payment_option="ALL_UPFRONT",
        upfront_amount="262800.00",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-upfront"}]
    }

    # Mock current coverage
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "50.0"},
                    }
                ]
            }
        ]
    }

    # Mock no expiring plans
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}

    # Mock successful purchase
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-upfront-12345"
    }

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200

    # Verify CreateSavingsPlan was called with upfront amount
    create_call = mock_clients["savingsplans"].create_savings_plan.call_args
    assert "upfrontPaymentAmount" in create_call[1], "Upfront amount should be included"
    assert create_call[1]["upfrontPaymentAmount"] == "262800.00"

    # Verify email contains upfront amount
    email_call = mock_clients["sns"].publish.call_args
    assert "Upfront Payment" in email_call[1]["Message"]
    assert "262,800.00" in email_call[1]["Message"]


def test_sagemaker_sp_purchase(mock_env_vars, mock_clients):
    """SageMaker Savings Plan purchase should handle coverage tracking correctly."""
    purchase_intent = _purchase_intent(
        sp_type="sagemaker",
        commitment="3.50",
        term="ONE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-sm-123"}]
    }

    # Mock current coverage
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "55.0"},
                    },
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "SageMakerSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "30.0"},
                    },
                ]
            }
        ]
    }

    # Mock no expiring plans
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}

    # Mock successful purchase
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-sm-12345678"
    }

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert mock_clients["savingsplans"].create_savings_plan.called
    assert mock_clients["sqs"].delete_message.called
    assert mock_clients["sns"].publish.called

    # Verify email content
    email_call = mock_clients["sns"].publish.call_args
    assert "sp-sm-12345678" in email_call[1]["Message"]


def test_purchase_api_error(mock_env_vars, mock_clients):
    """CreateSavingsPlan API error should be handled and message kept in queue."""
    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="1.00",
        term="THREE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-fail"}]
    }

    # Mock current coverage
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "50.0"},
                    }
                ]
            }
        ]
    }

    # Mock no expiring plans
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}

    # Mock CreateSavingsPlan API error
    mock_clients["savingsplans"].create_savings_plan.side_effect = ClientError(
        {"Error": {"Code": "InternalFailure", "Message": "Internal service error"}},
        "CreateSavingsPlan",
    )

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert not mock_clients["sqs"].delete_message.called, "Message should stay in queue on failure"
    assert mock_clients["sns"].publish.called, "Summary email should be sent"

    # Verify email shows failed purchase
    email_call = mock_clients["sns"].publish.call_args
    assert "Failed Purchases: 1" in email_call[1]["Message"]
    assert "InternalFailure" in email_call[1]["Message"]


def test_expiring_plans_renewal(mock_env_vars, mock_clients):
    """Expiring Compute SP should trigger coverage adjustment to force renewal."""
    from datetime import datetime, timedelta

    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="5.00",
        term="THREE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-renewal"}]
    }

    # Mock current coverage (shows 70% but will be adjusted to 0% due to expiring plan)
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "70.0"},
                    }
                ]
            }
        ]
    }

    # Mock expiring Compute SP (expires in 5 days)
    end_time = (datetime.now(UTC) + timedelta(days=5)).isoformat()
    mock_clients["savingsplans"].describe_savings_plans.return_value = {
        "savingsPlans": [
            {
                "savingsPlanId": "sp-expiring-123",
                "savingsPlanType": "ComputeSavingsPlans",
                "commitment": "4.50",
                "end": end_time,
                "state": "active",
            }
        ]
    }

    # Mock successful purchase
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-renewal-12345"
    }

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert mock_clients["savingsplans"].create_savings_plan.called, (
        "Renewal purchase should execute"
    )
    assert mock_clients["sqs"].delete_message.called
    assert mock_clients["sns"].publish.called


def test_expiring_database_plans(mock_env_vars, mock_clients):
    """Expiring Database SP should trigger coverage adjustment."""
    from datetime import datetime, timedelta

    purchase_intent = _purchase_intent(
        sp_type="database",
        commitment="3.00",
        term="ONE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-db-renewal"}]
    }

    # Mock current coverage
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "60.0"},
                    },
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "DatabaseSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "65.0"},
                    },
                ]
            }
        ]
    }

    # Mock expiring Database SP
    end_time = (datetime.now(UTC) + timedelta(days=6)).isoformat()
    mock_clients["savingsplans"].describe_savings_plans.return_value = {
        "savingsPlans": [
            {
                "savingsPlanId": "sp-db-expiring-456",
                "savingsPlanType": "DatabaseSavingsPlans",
                "commitment": "2.50",
                "end": end_time,
                "state": "active",
            }
        ]
    }

    # Mock successful purchase
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-db-renewal-456"
    }

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert mock_clients["savingsplans"].create_savings_plan.called


def test_general_exception_handling(mock_env_vars, mock_clients):
    """General exceptions should be caught and reported."""
    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="1.00",
        term="THREE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-exception"}]
    }

    # Mock current coverage
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "50.0"},
                    }
                ]
            }
        ]
    }

    # Mock no expiring plans
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}

    # Mock general exception (not ClientError)
    mock_clients["savingsplans"].create_savings_plan.side_effect = RuntimeError(
        "Unexpected runtime error"
    )

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert not mock_clients["sqs"].delete_message.called, "Message should stay in queue on failure"
    assert mock_clients["sns"].publish.called, "Summary email should be sent"

    # Verify email shows failed purchase
    email_call = mock_clients["sns"].publish.call_args
    assert "Failed Purchases: 1" in email_call[1]["Message"]


def test_expiring_sagemaker_plans(mock_env_vars, mock_clients):
    """Expiring SageMaker SP should trigger coverage adjustment."""
    from datetime import datetime, timedelta

    purchase_intent = _purchase_intent(
        sp_type="sagemaker",
        commitment="2.00",
        term="ONE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-sm-renewal"}]
    }

    # Mock current coverage
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "SageMakerSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "55.0"},
                    },
                ]
            }
        ]
    }

    # Mock expiring SageMaker SP
    end_time = (datetime.now(UTC) + timedelta(days=4)).isoformat()
    mock_clients["savingsplans"].describe_savings_plans.return_value = {
        "savingsPlans": [
            {
                "savingsPlanId": "sp-sm-expiring-789",
                "savingsPlanType": "SageMakerSavingsPlans",
                "commitment": "1.50",
                "end": end_time,
                "state": "active",
            }
        ]
    }

    # Mock successful purchase
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-sm-renewal-789"
    }

    # Execute handler
    response = handler.handler({}, {})

    # Verify
    assert response["statusCode"] == 200
    assert mock_clients["savingsplans"].create_savings_plan.called


def test_spike_guard_blocks_purchase_on_usage_drop(mock_env_vars, mock_clients, monkeypatch):
    """Test spike guard blocks purchases when usage dropped since scheduling."""
    monkeypatch.setenv("SPIKE_GUARD_ENABLED", "true")
    monkeypatch.setenv("SPIKE_GUARD_SHORT_LOOKBACK_DAYS", "14")
    monkeypatch.setenv("SPIKE_GUARD_THRESHOLD_PERCENT", "20")
    monkeypatch.setenv("SPIKE_GUARD_LONG_LOOKBACK_DAYS", "90")
    monkeypatch.setenv("ENABLE_COMPUTE_SP", "true")
    monkeypatch.setenv("ENABLE_DATABASE_SP", "false")
    monkeypatch.setenv("ENABLE_SAGEMAKER_SP", "false")

    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="1.00",
        term="ONE_YEAR",
        payment_option="ALL_UPFRONT",
        upfront_amount="8760.00",
        scheduling_avg_hourly_total={"compute": 10.0},
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-guard"}]
    }
    mock_clients["sqs"].delete_message.return_value = {}
    mock_clients["sns"].publish.return_value = {"MessageId": "test-msg"}

    guard_results = {
        "compute": {
            "flagged": True,
            "baseline_avg": 10.0,
            "current_avg": 7.0,
            "change_percent": 30.0,
        }
    }

    with patch(
        "shared.usage_decline_check.run_purchasing_spike_guard",
        return_value=guard_results,
    ):
        response = handler.handler({}, {})

    assert response["statusCode"] == 200
    body = json.loads(response["body"])
    assert body["purchases_executed"] == 0
    assert mock_clients["sqs"].delete_message.called
    assert mock_clients["sns"].publish.called
    subject = mock_clients["sns"].publish.call_args[1]["Subject"]
    assert "Blocked" in subject


def test_spike_guard_allows_purchase_when_no_drop(mock_env_vars, mock_clients, monkeypatch):
    """Test spike guard allows purchase when usage hasn't dropped."""
    monkeypatch.setenv("SPIKE_GUARD_ENABLED", "true")
    monkeypatch.setenv("SPIKE_GUARD_SHORT_LOOKBACK_DAYS", "14")
    monkeypatch.setenv("SPIKE_GUARD_THRESHOLD_PERCENT", "20")
    monkeypatch.setenv("SPIKE_GUARD_LONG_LOOKBACK_DAYS", "90")
    monkeypatch.setenv("ENABLE_COMPUTE_SP", "true")
    monkeypatch.setenv("ENABLE_DATABASE_SP", "false")
    monkeypatch.setenv("ENABLE_SAGEMAKER_SP", "false")

    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="1.00",
        term="ONE_YEAR",
        payment_option="ALL_UPFRONT",
        upfront_amount="8760.00",
        scheduling_avg_hourly_total={"compute": 10.0},
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-guard2"}]
    }
    mock_clients["sns"].publish.return_value = {"MessageId": "test-msg"}

    guard_results = {
        "compute": {
            "flagged": False,
            "baseline_avg": 10.0,
            "current_avg": 9.5,
            "change_percent": 5.0,
        }
    }

    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "80.0"},
                    }
                ]
            }
        ]
    }
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-guard-ok-123"
    }
    mock_clients["sqs"].delete_message.return_value = {}

    with patch(
        "shared.usage_decline_check.run_purchasing_spike_guard",
        return_value=guard_results,
    ):
        response = handler.handler({}, {})

    assert response["statusCode"] == 200
    body = json.loads(response["body"])
    assert body["purchases_executed"] == 1


def test_spike_guard_skips_without_scheduling_avgs(mock_env_vars, mock_clients, monkeypatch):
    """Test spike guard is skipped when message doesn't contain scheduling averages."""
    monkeypatch.setenv("SPIKE_GUARD_ENABLED", "true")
    monkeypatch.setenv("SPIKE_GUARD_SHORT_LOOKBACK_DAYS", "14")
    monkeypatch.setenv("SPIKE_GUARD_THRESHOLD_PERCENT", "20")
    monkeypatch.setenv("SPIKE_GUARD_LONG_LOOKBACK_DAYS", "90")

    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="1.00",
        term="ONE_YEAR",
        payment_option="ALL_UPFRONT",
        upfront_amount="8760.00",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-no-avg"}]
    }
    mock_clients["sns"].publish.return_value = {"MessageId": "test-msg"}

    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "80.0"},
                    }
                ]
            }
        ]
    }
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-no-avg-123"
    }
    mock_clients["sqs"].delete_message.return_value = {}

    response = handler.handler({}, {})

    assert response["statusCode"] == 200
    body = json.loads(response["body"])
    assert body["purchases_executed"] == 1


def test_cooldown_blocks_recently_purchased_type(mock_env_vars, mock_clients, monkeypatch):
    """Cooldown should block purchases for SP types purchased within the cooldown window."""
    from datetime import datetime, timedelta

    monkeypatch.setenv("PURCHASE_COOLDOWN_DAYS", "7")

    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="1.00",
        term="ONE_YEAR",
        payment_option="ALL_UPFRONT",
        upfront_amount="8760.00",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-cooldown"}]
    }
    mock_clients["sqs"].delete_message.return_value = {}
    mock_clients["sns"].publish.return_value = {"MessageId": "test-msg"}

    recent_start = (datetime.now(UTC) - timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    mock_clients["savingsplans"].describe_savings_plans.return_value = {
        "savingsPlans": [
            {
                "savingsPlanId": "sp-recent-123",
                "savingsPlanType": "Compute",
                "start": recent_start,
                "state": "active",
            }
        ]
    }

    response = handler.handler({}, {})

    assert response["statusCode"] == 200
    body = json.loads(response["body"])
    assert body["purchases_executed"] == 0
    assert mock_clients["sqs"].delete_message.called
    assert not mock_clients["savingsplans"].create_savings_plan.called


def test_cooldown_allows_different_type(mock_env_vars, mock_clients, monkeypatch):
    """Cooldown on compute should not block database purchases."""
    from datetime import datetime, timedelta

    monkeypatch.setenv("PURCHASE_COOLDOWN_DAYS", "7")

    purchase_intent = _purchase_intent(
        sp_type="database",
        commitment="1.00",
        term="ONE_YEAR",
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-db-cd"}]
    }
    mock_clients["sns"].publish.return_value = {"MessageId": "test-msg"}

    recent_start = (datetime.now(UTC) - timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    far_future_end = (datetime.now(UTC) + timedelta(days=365)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    mock_clients["savingsplans"].describe_savings_plans.return_value = {
        "savingsPlans": [
            {
                "savingsPlanId": "sp-recent-compute",
                "savingsPlanType": "Compute",
                "start": recent_start,
                "end": far_future_end,
                "state": "active",
                "commitment": "1.00",
            }
        ]
    }

    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "DatabaseSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "50.0"},
                    }
                ]
            }
        ]
    }
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-db-new-456"
    }
    mock_clients["sqs"].delete_message.return_value = {}

    response = handler.handler({}, {})

    assert response["statusCode"] == 200
    body = json.loads(response["body"])
    assert body["purchases_executed"] == 1
    assert mock_clients["savingsplans"].create_savings_plan.called


def test_strategy_context_in_email(mock_env_vars, mock_clients):
    """Strategy context from scheduler should appear in the purchase email."""
    purchase_intent = _purchase_intent(
        sp_type="compute",
        commitment="1.50",
        term="THREE_YEAR",
        strategy="dynamic+gap_split",
        estimated_savings_percentage=34.8,
        details={
            "coverage": {"current": 7.23, "target": 100.0, "gap": 92.77, "added": 92.77},
            "spending": {"total": 5.0, "covered": 0.36, "uncovered": 4.64},
        },
    )

    mock_clients["sqs"].receive_message.return_value = {
        "Messages": [{"Body": json.dumps(purchase_intent), "ReceiptHandle": "receipt-strategy"}]
    }
    mock_clients["ce"].get_savings_plans_coverage.return_value = {
        "SavingsPlansCoverages": [
            {
                "Groups": [
                    {
                        "Attributes": {"SAVINGS_PLANS_TYPE": "ComputeSavingsPlans"},
                        "Coverage": {"CoveragePercentage": "50.0"},
                    }
                ]
            }
        ]
    }
    mock_clients["savingsplans"].describe_savings_plans.return_value = {"savingsPlans": []}
    mock_clients["savingsplans"].create_savings_plan.return_value = {
        "savingsPlanId": "sp-strategy-123"
    }

    response = handler.handler({}, {})

    assert response["statusCode"] == 200
    email_call = mock_clients["sns"].publish.call_args
    email_body = email_call[1]["Message"]
    assert "Strategy: dynamic+gap_split" in email_body
    assert "Estimated Savings: 34.8%" in email_body
    assert "Coverage: 7.23% -> 100.00% (+92.77%)" in email_body
