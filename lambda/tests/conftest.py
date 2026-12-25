"""
Shared pytest fixtures for all Lambda tests.

Provides AWS API response fixtures loaded from real anonymized AWS responses.

All Lambda tests MUST follow these rules:
1. Test ONLY through handler.handler(event, context) entry point
2. Mock ONLY AWS client responses (never internal functions or shared modules)
3. Use aws_mock_builder for consistent AWS response structures
4. Verify behavior through handler outputs and AWS calls
"""

import itertools
import json
import time
from pathlib import Path
from unittest.mock import Mock, patch

import pytest


FIXTURES_DIR = Path(__file__).parent / "fixtures" / "aws_responses"


@pytest.fixture
def aws_response():
    """
    Load AWS API response fixtures.

    Usage:
        def test_something(aws_response):
            response = aws_response('describe_savings_plans.json')
            # Use response in your test

    Available fixtures:
        - describe_savings_plans.json
        - create_savings_plan.json
        - get_cost_and_usage.json
        - get_savings_plans_coverage_grouped.json
        - get_savings_plans_coverage_history.json
        - get_savings_plans_utilization.json
        - recommendation_compute_sp.json
        - recommendation_database_sp.json
        - recommendation_sagemaker_sp.json
    """

    def _load(filename: str) -> dict:
        fixture_path = FIXTURES_DIR / filename
        if not fixture_path.exists():
            raise FileNotFoundError(f"Fixture file not found: {fixture_path}")
        with open(fixture_path) as f:
            return json.load(f)

    return _load


@pytest.fixture
def aws_describe_savings_plans(aws_response):
    """Fixture for describe_savings_plans API response."""
    return aws_response("describe_savings_plans.json")


@pytest.fixture
def aws_get_cost_and_usage(aws_response):
    """Fixture for get_cost_and_usage API response."""
    return aws_response("get_cost_and_usage.json")


@pytest.fixture
def aws_get_savings_plans_coverage_grouped(aws_response):
    """Fixture for get_savings_plans_coverage (grouped by SERVICE) API response."""
    return aws_response("get_savings_plans_coverage_grouped.json")


@pytest.fixture
def aws_get_savings_plans_coverage_history(aws_response):
    """Fixture for get_savings_plans_coverage (ungrouped history) API response."""
    return aws_response("get_savings_plans_coverage_history.json")


@pytest.fixture
def aws_get_savings_plans_utilization(aws_response):
    """Fixture for get_savings_plans_utilization API response."""
    return aws_response("get_savings_plans_utilization.json")


@pytest.fixture
def aws_recommendation_compute_sp(aws_response):
    """Fixture for Compute SP recommendation API response (empty)."""
    return aws_response("recommendation_compute_sp.json")


@pytest.fixture
def aws_recommendation_database_sp(aws_response):
    """Fixture for Database SP recommendation API response."""
    return aws_response("recommendation_database_sp.json")


@pytest.fixture
def aws_recommendation_sagemaker_sp(aws_response):
    """Fixture for SageMaker SP recommendation API response."""
    return aws_response("recommendation_sagemaker_sp.json")


@pytest.fixture
def aws_create_savings_plan(aws_response):
    """Fixture for create_savings_plan API response."""
    return aws_response("create_savings_plan.json")


@pytest.fixture
def aws_mock_builder(aws_response):
    """
    Build AWS API responses with easy overrides while maintaining real structure.

    Usage:
        def test_coverage(aws_mock_builder, mock_ce_client):
            # Use real AWS structure with custom coverage percentage
            mock_ce_client.get_savings_plans_coverage.return_value = aws_mock_builder.coverage(
                coverage_percentage=85.5
            )

        def test_recommendations(aws_mock_builder, mock_ce_client):
            # Use real recommendation structure with custom commitment
            mock_ce_client.get_savings_plans_purchase_recommendation.return_value = (
                aws_mock_builder.recommendation('database', hourly_commitment=20.0)
            )
    """
    import copy

    class AwsMockBuilder:
        """Builder for AWS API responses with customization support."""

        def __init__(self, loader):
            self._load = loader

        def describe_savings_plans(self, plans_count=2, state="active", **overrides):
            """
            Create describe_savings_plans response.

            Args:
                plans_count: Number of plans to include (default: 2)
                state: Plan state (default: 'active')
                **overrides: Additional overrides

            Returns:
                dict: SavingsPlans API response
            """
            data = copy.deepcopy(self._load("describe_savings_plans.json"))

            # Adjust number of plans
            if plans_count != len(data["savingsPlans"]):
                data["savingsPlans"] = data["savingsPlans"][:plans_count]

            # Apply state filter
            for plan in data["savingsPlans"]:
                plan["state"] = overrides.get("state", state)

            return data

        def coverage(self, coverage_percentage=None, services=None, empty=False, **overrides):
            """
            Create get_savings_plans_coverage response.

            Args:
                coverage_percentage: Override coverage % for all items (optional)
                services: List of services to include (default: all from fixture)
                empty: Return empty coverage (default: False)
                **overrides: Additional field overrides

            Returns:
                dict: Cost Explorer coverage response
            """
            if empty:
                return {"SavingsPlansCoverages": []}

            data = copy.deepcopy(self._load("get_savings_plans_coverage_grouped.json"))

            # Filter by services if specified
            if services:
                data["SavingsPlansCoverages"] = [
                    item
                    for item in data["SavingsPlansCoverages"]
                    if item["Attributes"]["SERVICE"] in services
                ]

            # Override coverage percentage if specified
            if coverage_percentage is not None:
                for item in data["SavingsPlansCoverages"]:
                    item["Coverage"]["CoveragePercentage"] = str(coverage_percentage)

            return data

        def coverage_history(self, coverage_percentage=None, days=None, **overrides):
            """
            Create get_savings_plans_coverage response (ungrouped history).

            Args:
                coverage_percentage: Override coverage % for all days (optional)
                days: Number of days to include (default: all from fixture)
                **overrides: Additional field overrides

            Returns:
                dict: Cost Explorer coverage history response
            """
            data = copy.deepcopy(self._load("get_savings_plans_coverage_history.json"))

            # Limit number of days if specified
            if days:
                data["SavingsPlansCoverages"] = data["SavingsPlansCoverages"][:days]

            # Override coverage percentage if specified
            if coverage_percentage is not None:
                for item in data["SavingsPlansCoverages"]:
                    item["Coverage"]["CoveragePercentage"] = str(coverage_percentage)

            return data

        def recommendation(
            self, sp_type="database", hourly_commitment=None, empty=False, **overrides
        ):
            """
            Create get_savings_plans_purchase_recommendation response.

            Args:
                sp_type: Type of SP ('compute', 'database', 'sagemaker')
                hourly_commitment: Override hourly commitment (optional)
                empty: Return empty recommendation (default: False)
                **overrides: Additional field overrides

            Returns:
                dict: Cost Explorer recommendation response
            """
            data = copy.deepcopy(self._load(f"recommendation_{sp_type}_sp.json"))

            if empty:
                data["SavingsPlansPurchaseRecommendation"] = {}
                return data

            # Override hourly commitment if specified
            if hourly_commitment is not None:
                rec = data.get("SavingsPlansPurchaseRecommendation", {})
                details = rec.get("SavingsPlansPurchaseRecommendationDetails", [])
                if details:
                    # Format as string with 3 decimal places to match AWS API format
                    formatted_commitment = (
                        f"{hourly_commitment:.3f}"
                        if isinstance(hourly_commitment, (int, float))
                        else str(hourly_commitment)
                    )
                    details[0]["HourlyCommitmentToPurchase"] = formatted_commitment
                    # Also update summary
                    summary = rec.get("SavingsPlansPurchaseRecommendationSummary", {})
                    if summary:
                        summary["HourlyCommitmentToPurchase"] = formatted_commitment

            return data

        def utilization(self, utilization_percentage=None, days=None, **overrides):
            """
            Create get_savings_plans_utilization response.

            Args:
                utilization_percentage: Override utilization % for all days (optional)
                days: Number of days to include (default: all from fixture)
                **overrides: Additional field overrides

            Returns:
                dict: Cost Explorer utilization response
            """
            data = copy.deepcopy(self._load("get_savings_plans_utilization.json"))

            # Limit number of days if specified
            if days:
                data["SavingsPlansUtilizationsByTime"] = data["SavingsPlansUtilizationsByTime"][
                    :days
                ]

            # Override utilization percentage if specified
            if utilization_percentage is not None:
                for item in data["SavingsPlansUtilizationsByTime"]:
                    item["Utilization"]["UtilizationPercentage"] = str(utilization_percentage)

            return data

        def cost_and_usage(self, days=None, **overrides):
            """
            Create get_cost_and_usage response.

            Args:
                days: Number of days to include (default: all from fixture)
                **overrides: Additional field overrides

            Returns:
                dict: Cost Explorer cost and usage response
            """
            data = copy.deepcopy(self._load("get_cost_and_usage.json"))

            # Limit number of days if specified
            if days:
                data["ResultsByTime"] = data["ResultsByTime"][:days]

            return data

        def create_savings_plan(self, savings_plan_id=None, **overrides):
            """
            Create create_savings_plan response.

            Args:
                savings_plan_id: Override the returned SP ID (optional)
                **overrides: Additional field overrides

            Returns:
                dict: SavingsPlans create_savings_plan response
            """
            data = copy.deepcopy(self._load("create_savings_plan.json"))

            # Override SP ID if specified
            if savings_plan_id:
                data["savingsPlanId"] = savings_plan_id

            return data

    return AwsMockBuilder(aws_response)


class FakeSqs:
    """
    In-memory SQS queue with visibility timeouts, delays and one receipt handle per delivery.

    Its clock only advances by the wait time of receives that find nothing. Use at() to make
    something happen at a given time.
    """

    def __init__(self):
        self.now = 0
        self.empty_receives = 0  # Receives to answer empty although messages are visible
        self.messages = {}
        self._events = []
        self._ids = itertools.count()

    def put(self, body, message_id=None, age=60, hidden_for=0, delayed_for=0):
        """Queue a message sent age seconds ago, in flight or delayed for some time."""
        message_id = message_id or f"id-{next(self._ids)}"
        self.messages[message_id] = {
            "body": body if isinstance(body, str) else json.dumps(body),
            "sent": int((time.time() + self.now - age) * 1000),
            "visible_at": self.now + max(hidden_for, delayed_for),
            "delayed": delayed_for > 0,
            "receives": 0,
        }
        return message_id

    def at(self, seconds, action):
        self._events.append((seconds, action))

    def bodies(self):
        return [json.loads(m["body"]) for m in self.messages.values()]

    def send_message(self, **params):
        return {"MessageId": self.put(params["MessageBody"], age=0)}

    def receive_message(self, **params):
        visible = [i for i, m in self.messages.items() if m["visible_at"] <= self.now]
        if self.empty_receives or not visible:
            self.empty_receives = max(0, self.empty_receives - 1)
            self._advance(params["WaitTimeSeconds"])
            return {}

        batch = []
        for message_id in visible[: params["MaxNumberOfMessages"]]:
            message = self.messages[message_id]
            message["receives"] += 1
            message["visible_at"] = self.now + params.get("VisibilityTimeout", 300)
            message["delayed"] = False
            received = {
                "MessageId": message_id,
                "ReceiptHandle": f"{message_id}#{message['receives']}",
                "Body": message["body"],
            }
            if "SentTimestamp" in params.get("MessageSystemAttributeNames", []):
                received["Attributes"] = {"SentTimestamp": str(message["sent"])}
            batch.append(received)
        return {"Messages": batch}

    def delete_message(self, **params):
        """Like SQS, succeed without deleting when the receipt handle is outdated."""
        message_id, receives = params["ReceiptHandle"].rsplit("#", 1)
        if message_id in self.messages and self.messages[message_id]["receives"] == int(receives):
            del self.messages[message_id]
        return {}

    def get_queue_attributes(self, **params):
        hidden = [m for m in self.messages.values() if m["visible_at"] > self.now]
        delayed = sum(m["delayed"] for m in hidden)
        counts = {
            "ApproximateNumberOfMessages": len(self.messages) - len(hidden),
            "ApproximateNumberOfMessagesNotVisible": len(hidden) - delayed,
            "ApproximateNumberOfMessagesDelayed": delayed,
        }
        return {"Attributes": {name: str(counts[name]) for name in params["AttributeNames"]}}

    def _advance(self, seconds):
        self.now += seconds
        due = [action for at, action in self._events if at <= self.now]
        self._events = [(at, action) for at, action in self._events if at > self.now]
        for action in due:
            action()


@pytest.fixture
def fake_sqs(mock_clients):
    """Back the mocked SQS client of the test module with a FakeSqs."""
    sqs = FakeSqs()
    for operation in ("send_message", "receive_message", "delete_message", "get_queue_attributes"):
        getattr(mock_clients["sqs"], operation).side_effect = getattr(sqs, operation)
    with patch("shared.queue_adapter.time", Mock(monotonic=lambda: sqs.now)):
        yield sqs
