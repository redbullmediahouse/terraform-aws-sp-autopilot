"""Pagination for AWS APIs that boto3 has no built-in paginator for."""

from collections.abc import Callable, Iterator
from typing import Any


def iter_pages(
    api_call: Callable[..., Any], params: dict[str, Any], token_key: str
) -> Iterator[dict[str, Any]]:
    """
    Yield every response page of an AWS API call.

    Args:
        api_call: Boto3 client method
        params: Request parameters, without a page token
        token_key: Name of the page token in requests and responses. AWS is not consistent
            here: Cost Explorer uses "NextToken", Savings Plans uses "nextToken"
    """
    response = api_call(**params)
    yield response
    while token := response.get(token_key):
        response = api_call(**params, **{token_key: token})
        yield response
