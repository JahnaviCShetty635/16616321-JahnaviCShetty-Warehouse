"""Request validation and error envelope tests."""

from __future__ import annotations

import copy

import httpx
import pytest

from tests.helpers import move_body, pick_body, receive_body


def _error(response: httpx.Response) -> dict:
    payload = response.json()
    assert set(payload.keys()) == {"error"}
    assert set(payload["error"].keys()) == {"code", "message", "details"}
    assert isinstance(payload["error"]["message"], str) and payload["error"]["message"]
    return payload["error"]


@pytest.mark.parametrize(
    "quantity",
    [0, -1, 1.5, "10", True, None, 1_000_000_000_001],
)
def test_quantity_must_be_a_positive_bounded_integer(
    client: httpx.Client, quantity: object
) -> None:
    body = receive_body()
    body["quantity"] = quantity
    response = client.post("/inventory/receive", json=body)
    assert response.status_code == 422, response.text
    error = _error(response)
    assert error["code"] == "VALIDATION_ERROR"
    assert any("quantity" in item["loc"] for item in error["details"]["errors"])


@pytest.mark.parametrize("missing_field", ["transaction_id", "operator", "bin", "sku", "batch", "quantity"])
def test_required_fields_are_enforced(client: httpx.Client, missing_field: str) -> None:
    body = receive_body()
    del body[missing_field]
    response = client.post("/inventory/receive", json=body)
    assert response.status_code == 422
    error = _error(response)
    assert error["code"] == "VALIDATION_ERROR"
    assert any(missing_field in item["loc"] for item in error["details"]["errors"])


@pytest.mark.parametrize("bad_id", ["not-a-uuid", 123, "", None])
def test_transaction_id_must_be_a_uuid(client: httpx.Client, bad_id: object) -> None:
    body = receive_body()
    body["transaction_id"] = bad_id
    response = client.post("/inventory/receive", json=body)
    assert response.status_code == 422
    assert _error(response)["code"] == "VALIDATION_ERROR"


def test_unknown_fields_are_rejected(client: httpx.Client) -> None:
    response = client.post("/inventory/receive", json=receive_body(unexpected="value"))
    assert response.status_code == 422
    error = _error(response)
    assert error["code"] == "VALIDATION_ERROR"
    assert any("unexpected" in item["loc"] for item in error["details"]["errors"])


@pytest.mark.parametrize("bad_code", ["BIN/1", "BIN 1", "-BIN", "", "A" * 65, "BIN\nX"])
def test_identifier_format_is_validated(client: httpx.Client, bad_code: str) -> None:
    body = receive_body()
    body["bin"] = bad_code
    response = client.post("/inventory/receive", json=body)
    assert response.status_code == 422
    assert _error(response)["code"] == "VALIDATION_ERROR"


def test_operator_and_device_are_validated(client: httpx.Client) -> None:
    whitespace_operator = receive_body(operator="   ")
    response = client.post("/inventory/receive", json=whitespace_operator)
    assert response.status_code == 422

    too_long_operator = receive_body(operator="x" * 129)
    assert client.post("/inventory/receive", json=too_long_operator).status_code == 422

    long_device = receive_body(device_id="d" * 65)
    assert client.post("/inventory/receive", json=long_device).status_code == 422

    control_char = receive_body()
    control_char["operator"] = "alice\x00bob"
    assert client.post("/inventory/receive", json=control_char).status_code == 422


def test_occurred_at_requires_a_timezone_and_is_normalized(client: httpx.Client) -> None:
    naive = receive_body(occurred_at="2026-01-02T03:04:05")
    response = client.post("/inventory/receive", json=naive)
    assert response.status_code == 422

    offset = receive_body(occurred_at="2026-01-02T05:04:05+02:00")
    accepted = client.post("/inventory/receive", json=offset)
    assert accepted.status_code == 201, accepted.text
    assert accepted.json()["occurred_at"].startswith("2026-01-02T03:04:05")


@pytest.mark.parametrize(
    "boundary_timestamp",
    [
        "9999-12-31T23:59:59-23:59",  # UTC conversion overflows past year 9999
        "0001-01-01T00:00:00+23:59",  # UTC conversion underflows before year 0001
    ],
)
def test_occurred_at_utc_conversion_overflow_is_a_validation_error(
    client: httpx.Client, boundary_timestamp: str
) -> None:
    response = client.post(
        "/inventory/receive", json=receive_body(occurred_at=boundary_timestamp)
    )
    assert response.status_code == 422, response.text
    error = _error(response)
    assert error["code"] == "VALIDATION_ERROR"
    assert any("occurred_at" in item["loc"] for item in error["details"]["errors"])
    assert client.get("/inventory/BIN-1").status_code == 404  # no partial mutation


def test_move_requires_distinct_bins(client: httpx.Client) -> None:
    response = client.post(
        "/inventory/move", json=move_body(from_bin="BIN-1", to_bin="BIN-1")
    )
    assert response.status_code == 422
    error = _error(response)
    assert error["code"] == "VALIDATION_ERROR"
    assert any("different bins" in item["msg"] for item in error["details"]["errors"])


def test_malformed_json_and_wrong_content_type_are_rejected(client: httpx.Client) -> None:
    malformed = client.post(
        "/inventory/receive",
        content=b'{"transaction_id": ',
        headers={"Content-Type": "application/json"},
    )
    assert malformed.status_code == 422
    assert _error(malformed)["code"] == "VALIDATION_ERROR"

    wrong_type = client.post(
        "/inventory/receive",
        content="not json",
        headers={"Content-Type": "text/plain"},
    )
    assert wrong_type.status_code == 422
    assert _error(wrong_type)["code"] == "VALIDATION_ERROR"


def test_query_parameters_are_validated(client: httpx.Client) -> None:
    assert client.get("/transactions/BIN-1", params={"limit": 0}).status_code == 422
    assert client.get("/transactions/BIN-1", params={"limit": 101}).status_code == 422
    assert client.get("/transactions/BIN-1", params={"before_seq": 0}).status_code == 422
    assert client.get("/transactions/BIN-1", params={"before_seq": "abc"}).status_code == 422


def test_http_errors_use_the_consistent_error_envelope(client: httpx.Client) -> None:
    missing_route = client.get("/does-not-exist")
    assert missing_route.status_code == 404
    assert _error(missing_route)["code"] == "NOT_FOUND"

    wrong_method = client.post("/inventory/BIN-1", json={})
    assert wrong_method.status_code == 405
    assert _error(wrong_method)["code"] == "METHOD_NOT_ALLOWED"


def test_whitespace_is_trimmed_and_unknown_request_is_not_mutated(client: httpx.Client) -> None:
    body = receive_body(bin=" BIN-1 ", sku=" SKU-1 ", batch=" LOT-1 ", operator=" alice ")
    original = copy.deepcopy(body)
    response = client.post("/inventory/receive", json=body)
    assert response.status_code == 201, response.text
    assert response.json()["operator"] == "alice"
    assert response.json()["balances"][0]["bin"] == "BIN-1"
    assert body == original  # server processing did not alter the caller's dict


def test_pick_payload_works_without_receive_only_fields(client: httpx.Client) -> None:
    # Pick and move use their own schemas; a receive-only field is rejected.
    response = client.post("/inventory/pick", json=pick_body(warehouse="MAIN"))
    assert response.status_code == 422
    assert _error(response)["code"] == "VALIDATION_ERROR"
