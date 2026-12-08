import base64
import copy
import json
from pathlib import Path
from typing import cast

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from tools.transport_transcript import EXPECTED, Scenario, compare_transcripts, verify_request


def test_transcripts_reject_agreement_on_wrong_scenario() -> None:
    wrong = copy.deepcopy(EXPECTED[Scenario.REST_TICKS])
    wrong["accounts"] = ["123456"]
    with pytest.raises(ValueError, match="Python transcript mismatch: accounts"):
        compare_transcripts(Scenario.REST_TICKS, wrong, wrong)


def test_transcripts_reject_mismatch_without_reporting_values() -> None:
    expected = EXPECTED[Scenario.REST_TICKS]
    wrong = {**expected, "subscriptions": [{"event": "ticks", "instruments": ["secret-marker"]}]}
    with pytest.raises(ValueError, match="Go transcript mismatch: subscriptions") as error:
        compare_transcripts(Scenario.REST_TICKS, expected, wrong)
    assert "secret-marker" not in str(error.value)
    compare_transcripts(Scenario.REST_TICKS, expected, expected)


@pytest.mark.parametrize(
    ("field", "value"), [("order_ids", ["1002", "1003"]), ("outcome", "ProtocolError")]
)
def test_order_history_requires_only_first_order_and_repeated_cursor_outcome(
    field: str, value: object
) -> None:
    scenario = Scenario.ORDERS_HISTORY_REPEATED_CURSOR
    expected = EXPECTED[scenario]
    with pytest.raises(ValueError, match=f"{scenario}: Go transcript mismatch: {field}"):
        compare_transcripts(scenario, expected, {**expected, field: value})


def test_recovery_rejects_stale_snapshot_even_when_peers_agree() -> None:
    scenario = Scenario.TRADING_RECOVERY
    wrong = copy.deepcopy(EXPECTED[scenario])
    events = cast(list[dict[str, object]], wrong["events"])
    events[3] = events[0]
    with pytest.raises(ValueError, match="trading_recovery: Python transcript mismatch: events"):
        compare_transcripts(scenario, wrong, wrong)


def test_account_state_recovery_rejects_stale_equity_even_when_peers_agree() -> None:
    scenario = Scenario.ACCOUNT_STATE_RECOVERY
    expected = EXPECTED[scenario]
    wrong = copy.deepcopy(expected)
    events = cast(list[dict[str, object]], wrong["events"])
    events[2]["equity"] = events[0]["equity"]
    with pytest.raises(
        ValueError, match=r"^account_state_recovery: Python transcript mismatch: events$"
    ):
        compare_transcripts(scenario, wrong, wrong)

    compare_transcripts(scenario, expected, expected)


@pytest.mark.parametrize("field", ["leaked_transaction", "extra_gap", "wrong_outcome"])
def test_missing_snapshot_rejects_extra_events_and_normal_close(field: str) -> None:
    scenario = Scenario.TRADING_MISSING_SNAPSHOT
    expected = EXPECTED[scenario]
    wrong = copy.deepcopy(expected)
    events = cast(list[dict[str, object]], wrong["events"])
    recovery_events = cast(list[dict[str, object]], EXPECTED[Scenario.TRADING_RECOVERY]["events"])
    if field == "leaked_transaction":
        events.append(recovery_events[-1])
    elif field == "extra_gap":
        events.append(events[-1])
    else:
        wrong["outcome"] = "normal_close"
    mismatch = "outcome" if field == "wrong_outcome" else "events"
    with pytest.raises(ValueError, match=f"{scenario}: Go transcript mismatch: {mismatch}"):
        compare_transcripts(scenario, expected, wrong)


@pytest.mark.parametrize("failure", ["update_first", "stale_snapshot", "absent_snapshot"])
def test_hmr_recovery_requires_fresh_empty_snapshot_before_update(failure: str) -> None:
    scenario = Scenario.HMR_RECOVERY
    wrong = copy.deepcopy(EXPECTED[scenario])
    events = cast(list[dict[str, object]], wrong["events"])
    if failure == "update_first":
        events[2], events[3] = events[3], events[2]
    elif failure == "stale_snapshot":
        events[2] = events[0]
    else:
        del events[2]
    with pytest.raises(ValueError, match=f"{scenario}: Python transcript mismatch: events"):
        compare_transcripts(scenario, wrong, wrong)


@pytest.mark.parametrize("extra_event", ["gap", "update"])
def test_hmr_missing_snapshot_rejects_extra_events(extra_event: str) -> None:
    scenario = Scenario.HMR_MISSING_SNAPSHOT
    expected = EXPECTED[scenario]
    recovery = cast(list[dict[str, object]], EXPECTED[Scenario.HMR_RECOVERY]["events"])
    extra = next(event for event in recovery if event["kind"] == extra_event)
    wrong = {**expected, "events": [*cast(list[object], expected["events"]), extra]}
    with pytest.raises(ValueError, match=f"{scenario}: Go transcript mismatch: events"):
        compare_transcripts(scenario, expected, wrong)


@pytest.mark.parametrize(
    ("scenario", "event"),
    [(Scenario.HMR_RECOVERY, "hmr"), (Scenario.INSTRUMENT_RECOVERY, "instruments")],
)
@pytest.mark.parametrize("selection", [{}, {"instruments": ["all"]}])
def test_recovery_requires_explicit_instrument_on_resubscription(
    scenario: Scenario, event: str, selection: dict[str, object]
) -> None:
    expected = EXPECTED[scenario]
    first, _ = cast(list[object], expected["subscriptions"])
    wrong = {**expected, "subscriptions": [first, {"event": event, **selection}]}
    with pytest.raises(ValueError, match=f"{scenario}: Go transcript mismatch: subscriptions"):
        compare_transcripts(scenario, expected, wrong)


@pytest.mark.parametrize(
    "failure",
    [
        "missing_update",
        "reordered",
        "wrong_gap",
        "wrong_reconnect_attempt",
        "wrong_deleted_instrument",
        "stale_volume",
        "wrong_volume",
    ],
)
def test_instrument_recovery_requires_ordered_events_and_model_values(failure: str) -> None:
    scenario = Scenario.INSTRUMENT_RECOVERY
    wrong = copy.deepcopy(EXPECTED[scenario])
    events = cast(list[dict[str, object]], wrong["events"])
    if failure == "missing_update":
        del events[2]
    elif failure == "reordered":
        events[2], events[3] = events[3], events[2]
    elif failure == "wrong_gap":
        events[1]["close_code"] = 1000
    elif failure == "wrong_reconnect_attempt":
        events[1]["reconnect_attempt"] = 2
    elif failure == "wrong_deleted_instrument":
        events[3]["instrument"] = "GBPUSD"
    elif failure == "stale_volume":
        events[2]["volume_min"] = events[0]["volume_min"]
    else:
        events[2]["volume_min"] = "0.1"
    with pytest.raises(ValueError, match=f"{scenario}: Python transcript mismatch: events"):
        compare_transcripts(scenario, wrong, wrong)


@pytest.mark.parametrize("field", ["error", "account_id", "method", "path", "idempotency_key"])
def test_lost_ack_rejects_wrong_identity_without_reporting_values(field: str) -> None:
    scenario = Scenario.LOST_ACK
    expected = EXPECTED[scenario]
    outcome = cast(dict[str, str], expected["outcome"])
    wrong = {**expected, "outcome": {**outcome, field: "untrusted-value"}}

    with pytest.raises(ValueError, match="lost_ack: Go transcript mismatch: outcome") as error:
        compare_transcripts(scenario, expected, wrong)
    assert "untrusted-value" not in str(error.value)
    with pytest.raises(ValueError, match="lost_ack: Python transcript mismatch: outcome"):
        compare_transcripts(scenario, wrong, wrong)


@pytest.mark.parametrize(("field", "value"), [("post_count", 2), ("receipt", None)])
def test_lost_ack_requires_single_verified_receipt(field: str, value: object) -> None:
    expected = EXPECTED[Scenario.LOST_ACK]
    wrong = {**expected, field: value}
    with pytest.raises(ValueError, match=f"lost_ack: Python transcript mismatch: {field}"):
        compare_transcripts(Scenario.LOST_ACK, wrong, wrong)


@pytest.mark.parametrize("failure", ["foreign_selected", "snapshot_selected", "missing_match"])
def test_lost_ack_recovery_requires_a_matching_event_before_selection(failure: str) -> None:
    scenario = Scenario.LOST_ACK_RECOVERY
    wrong = copy.deepcopy(EXPECTED[scenario])
    events = cast(list[dict[str, object]], wrong["events"])
    if failure == "foreign_selected":
        events[1]["decision"] = "selected"
        events[1]["selected"] = {"operation_id": "790", "status": "success"}
    elif failure == "snapshot_selected":
        events[0]["selected"] = events[-1]["selected"]
    else:
        events.pop()
    with pytest.raises(ValueError, match=f"{scenario}: Python transcript mismatch: events"):
        compare_transcripts(scenario, wrong, wrong)


def test_request_signature_is_bound_to_received_target() -> None:
    vector = json.loads((Path(__file__).parent / "fixtures/signing-vector.json").read_text())
    key = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(vector["private_key_hex"])[:32])
    payload = vector["payload_utf8"].encode()

    def encode(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

    headers = {
        "exn-data": encode(payload),
        "exn-sign": encode(key.sign(payload)),
        "exn-idempotency-key": "",
    }
    verify_request("GET", vector["path"], headers)
    with pytest.raises(ValueError, match="Invalid signed request"):
        verify_request("GET", vector["path"] + "x", headers)
    headers["exn-sign"] = encode(b"x" * 64)
    with pytest.raises(ValueError, match="Invalid signed request"):
        verify_request("GET", vector["path"], headers)


def test_request_rejects_excessively_nested_signed_json(monkeypatch: pytest.MonkeyPatch) -> None:
    vector = json.loads((Path(__file__).parent / "fixtures/signing-vector.json").read_text())
    key = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(vector["private_key_hex"])[:32])
    payload = b'{"nested":[0]}'
    headers = {
        "exn-data": base64.urlsafe_b64encode(payload).rstrip(b"=").decode(),
        "exn-sign": base64.urlsafe_b64encode(key.sign(payload)).rstrip(b"=").decode(),
        "exn-idempotency-key": "",
    }

    def too_deep(*args: object, **kwargs: object) -> None:
        # The real depth limit differs between Python versions, so raise it directly.
        raise RecursionError

    monkeypatch.setattr(json, "loads", too_deep)
    with pytest.raises(ValueError, match=r"^Invalid signed request$") as error:
        verify_request("GET", vector["path"], headers)
    assert isinstance(error.value.__context__, RecursionError)
    assert error.value.__suppress_context__
