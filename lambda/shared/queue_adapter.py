"""
Queue adapter that supports both AWS SQS and local filesystem operations.

This module provides an abstraction layer over queue operations, allowing
Lambdas to work with either real SQS queues or local filesystem-based queues.
"""

import json
import logging
import time
from collections.abc import Callable, Sized
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import local_mode


logger = logging.getLogger(__name__)

# An empty receive doesn't prove the queue is empty: in-flight and delayed messages are never
# returned. Polling ends after this many receives in a row without anything new, and only if the
# queue's (approximate) message counts agree.
IDLE_RECEIVES = 2
POLL_WAIT_SECONDS = 2
SETTLE_TIMEOUT_SECONDS = 60

# The scheduler deletes what it receives straight away. Messages it leaves alone must not stay
# hidden for the queue's default, which is as long as the purchaser may run.
STALE_VISIBILITY_SECONDS = 30

MESSAGE_COUNT_ATTRIBUTES = [
    "ApproximateNumberOfMessages",
    "ApproximateNumberOfMessagesNotVisible",
    "ApproximateNumberOfMessagesDelayed",
]


class QueueBusyError(RuntimeError):
    """The queue holds messages of another run, so its content can't be acted on safely."""


def settle_timeout(context: Any) -> float:
    """Seconds to wait for other runs' messages, keeping most of the Lambda's time for its work."""
    remaining_millis = getattr(context, "get_remaining_time_in_millis", None)
    if remaining_millis is None:
        return SETTLE_TIMEOUT_SECONDS
    return min(SETTLE_TIMEOUT_SECONDS, remaining_millis() / 4000)


class QueueAdapter:
    """
    Adapter class for queue operations supporting both SQS and local filesystem.
    """

    def __init__(self, sqs_client: Any | None = None, queue_url: str | None = None):
        """
        Initialize the queue adapter.

        Args:
            sqs_client: Boto3 SQS client (required for AWS mode, ignored in local mode)
            queue_url: SQS queue URL (required for AWS mode, ignored in local mode)
        """
        self.is_local = local_mode.is_local_mode()
        self.sqs_client = sqs_client
        self.queue_url = queue_url

        if not self.is_local and (not sqs_client or not queue_url):
            raise ValueError("sqs_client and queue_url are required for AWS mode")

        if self.is_local:
            self.queue_dir = local_mode.get_queue_dir()
            logger.info(f"Queue adapter initialized in LOCAL mode (directory: {self.queue_dir})")
        else:
            logger.info(f"Queue adapter initialized in AWS mode (queue: {queue_url})")

    def delete_stale_messages(
        self, sent_before: datetime, timeout_seconds: float = SETTLE_TIMEOUT_SECONDS
    ) -> None:
        """
        Delete the messages sent before a point in time, and make sure none is left.

        Messages sent later belong to a concurrent run and are never deleted.

        Args:
            sent_before: Timezone-aware cutoff.
            timeout_seconds: How long to wait for in-flight and delayed messages (AWS mode only).

        Raises:
            QueueBusyError: If newer messages are queued, or messages stay in flight or delayed.
        """
        if self.is_local:
            self._delete_stale_messages_local(sent_before)
        else:
            self._delete_stale_messages_aws(sent_before, timeout_seconds)

    def _delete_stale_messages_local(self, sent_before: datetime) -> None:
        """Delete the message files last written before the cutoff."""
        deleted = newer = 0
        for file_path in self.queue_dir.glob("*.json"):
            try:
                if file_path.stat().st_mtime >= sent_before.timestamp():
                    newer += 1
                    continue
                file_path.unlink()
                deleted += 1
            except FileNotFoundError:
                logger.info(f"Already consumed by another run: {file_path.name}")

        logger.info(f"Deleted {deleted} stale message(s) from local queue")
        if newer:
            raise QueueBusyError(
                f"{newer} message(s) were queued by another run since {sent_before}"
            )

    def _delete_stale_messages_aws(self, sent_before: datetime, timeout_seconds: float) -> None:
        """Receive and delete stale messages; PurgeQueue would also delete newly sent ones."""
        # SentTimestamp has whole milliseconds; rounding down keeps messages sent in the same one
        cutoff_millis = int(sent_before.timestamp() * 1000)
        deleted = 0

        def delete_stale(batch: list[dict[str, Any]]) -> bool:
            nonlocal deleted
            stale = [m for m in batch if int(m["Attributes"]["SentTimestamp"]) < cutoff_millis]
            for message in stale:
                self._delete_message_aws(message["ReceiptHandle"])
            deleted += len(stale)
            newer = len(batch) - len(stale)
            if newer:
                raise QueueBusyError(
                    f"{newer} message(s) were queued by another run since {sent_before}"
                )
            return bool(stale)

        self._poll_until_settled(
            delete_stale,
            held=(),
            timeout_seconds=timeout_seconds,
            VisibilityTimeout=STALE_VISIBILITY_SECONDS,
            MessageSystemAttributeNames=["SentTimestamp"],
        )
        logger.info(f"Deleted {deleted} stale message(s) from SQS queue")

    def _poll_until_settled(
        self,
        handle_batch: Callable[[list[dict[str, Any]]], bool],
        held: Sized,
        timeout_seconds: float,
        **receive_params: Any,
    ) -> None:
        """
        Receive batches until the queue holds no message other than the caller's.

        Args:
            handle_batch: Processes a batch; returns whether it contained anything new.
            held: The messages the caller has received and not deleted.
            timeout_seconds: How long to wait for in-flight and delayed messages.
            receive_params: Extra ReceiveMessage parameters.

        Raises:
            QueueBusyError: If other messages are still in flight or delayed after the timeout.
        """
        deadline = time.monotonic() + timeout_seconds
        idle_receives = 0
        while True:
            response = self.sqs_client.receive_message(
                QueueUrl=self.queue_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=POLL_WAIT_SECONDS,
                **receive_params,
            )
            if handle_batch(response.get("Messages", [])):
                idle_receives = 0
                continue

            idle_receives += 1
            if idle_receives < IDLE_RECEIVES:
                continue
            outstanding = self._count_messages() - len(held)
            if outstanding <= 0:
                return
            if time.monotonic() >= deadline:
                raise QueueBusyError(
                    f"About {outstanding} queued message(s) are delayed or held by another run, "
                    f"still after waiting {timeout_seconds:.0f}s"
                )

    def _count_messages(self) -> int:
        """Approximate number of messages in the queue: visible, in flight and delayed."""
        attributes = self.sqs_client.get_queue_attributes(
            QueueUrl=self.queue_url, AttributeNames=MESSAGE_COUNT_ATTRIBUTES
        )["Attributes"]
        return sum(int(attributes[name]) for name in MESSAGE_COUNT_ATTRIBUTES)

    def send_message(self, message_body: dict[str, Any]) -> str:
        """
        Send a message to the queue.

        Args:
            message_body: Dictionary containing the message payload.

        Returns:
            str: Message ID (AWS) or filename (local mode).

        Raises:
            Exception: If sending the message fails.
        """
        if self.is_local:
            return self._send_message_local(message_body)
        return self._send_message_aws(message_body)

    def _send_message_local(self, message_body: dict[str, Any]) -> str:
        """Send message in local mode by writing to a JSON file."""
        # Generate a unique filename from client_token or timestamp
        client_token = message_body.get("client_token", f"msg-{datetime.now(UTC).timestamp()}")
        # Sanitize filename
        safe_filename = client_token.replace("/", "-").replace(":", "-")
        file_path = self.queue_dir / f"{safe_filename}.json"
        partial_path = self.queue_dir / f"{safe_filename}.json.partial"

        try:
            with open(partial_path, "w") as f:
                json.dump(message_body, f, indent=2, default=str)
            partial_path.replace(file_path)  # A concurrent reader never sees half a message

            logger.info(f"Sent local queue message: {file_path.name}")
            return file_path.name
        except Exception as e:
            logger.error(f"Failed to write local queue message: {e}")
            raise

    def _send_message_aws(self, message_body: dict[str, Any]) -> str:
        """Send message in AWS mode using SQS API."""
        try:
            response = self.sqs_client.send_message(
                QueueUrl=self.queue_url,
                MessageBody=json.dumps(message_body, indent=2, default=str),
            )
            message_id = response["MessageId"]
            logger.info(f"Sent SQS message: {message_id}")
            return message_id
        except Exception as e:
            logger.error(f"Failed to send SQS message: {e}")
            raise

    def receive_all_messages(
        self, timeout_seconds: float = SETTLE_TIMEOUT_SECONDS
    ) -> list[dict[str, Any]]:
        """
        Receive every message of the queue, each once.

        Args:
            timeout_seconds: How long to wait for in-flight and delayed messages (AWS mode only).

        Returns:
            List of message dictionaries with keys: MessageId, Body, ReceiptHandle.

        Raises:
            QueueBusyError: If messages stay in flight or delayed, so the list is incomplete.
        """
        if self.is_local:
            return self._receive_messages_local()
        return self._receive_all_messages_aws(timeout_seconds)

    def _receive_messages_local(self) -> list[dict[str, Any]]:
        """Receive messages in local mode by reading JSON files."""
        messages = []

        # Get all message files sorted by modification time (oldest first)
        message_files = sorted(self.queue_dir.glob("*.json"), key=lambda p: p.stat().st_mtime)

        for file_path in message_files:
            try:
                with open(file_path) as f:
                    message_body = json.load(f)

                messages.append(
                    {
                        "MessageId": file_path.stem,
                        "Body": json.dumps(message_body),
                        "ReceiptHandle": str(file_path),  # Use file path as receipt handle
                    }
                )
                logger.debug(f"Received local queue message: {file_path.name}")
            except Exception as e:
                logger.error(f"Failed to read queue file {file_path}: {e}")

        logger.info(f"Received {len(messages)} message(s) from local queue")
        return messages

    def _receive_all_messages_aws(self, timeout_seconds: float) -> list[dict[str, Any]]:
        """Receive all messages in AWS mode, tolerating redeliveries."""
        messages: dict[str, dict[str, Any]] = {}

        def collect(batch: list[dict[str, Any]]) -> bool:
            known = len(messages)
            for message in batch:
                # Deleting with the receipt handle of an earlier delivery may silently do nothing,
                # so the latest one replaces it.
                messages[message.get("MessageId") or message["ReceiptHandle"]] = message
            return len(messages) > known

        self._poll_until_settled(collect, held=messages, timeout_seconds=timeout_seconds)
        logger.info(f"Received {len(messages)} message(s) from SQS queue")
        return list(messages.values())

    def delete_message(self, receipt_handle: str) -> None:
        """
        Delete a message from the queue.

        Args:
            receipt_handle: SQS receipt handle (AWS) or file path (local mode).
        """
        if self.is_local:
            self._delete_message_local(receipt_handle)
        else:
            self._delete_message_aws(receipt_handle)

    def _delete_message_local(self, receipt_handle: str) -> None:
        """Delete message in local mode by removing the file."""
        try:
            file_path = Path(receipt_handle)
            if file_path.exists():
                file_path.unlink()
                logger.info(f"Deleted local queue message: {file_path.name}")
            else:
                logger.warning(f"Message file not found: {receipt_handle}")
        except Exception as e:
            logger.error(f"Failed to delete local queue message: {e}")
            raise

    def _delete_message_aws(self, receipt_handle: str) -> None:
        """Delete message in AWS mode using SQS API."""
        try:
            self.sqs_client.delete_message(QueueUrl=self.queue_url, ReceiptHandle=receipt_handle)
            logger.info("Deleted SQS message")
        except Exception as e:
            logger.error(f"Failed to delete SQS message: {e}")
            raise
