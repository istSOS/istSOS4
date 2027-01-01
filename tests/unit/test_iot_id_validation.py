import pytest
from app.utils.utils import check_iot_id_in_payload, extract_iot_id


@pytest.mark.parametrize("iot_id", [1, 42])
def test_extract_iot_id_accepts_integers(iot_id):
    assert extract_iot_id({"@iot.id": iot_id}) == iot_id


@pytest.mark.parametrize("bad_id", [True, False, "1", 1.5, None])
def test_extract_iot_id_rejects_booleans_and_non_ints(bad_id):
    with pytest.raises(
        ValueError,
        match=f"Expected int for '@iot.id', got {type(bad_id).__name__}",
    ):
        extract_iot_id({"@iot.id": bad_id})


def test_check_iot_id_in_payload_accepts_integer():
    check_iot_id_in_payload({"@iot.id": 7}, "Thing")


@pytest.mark.parametrize("bad_id", [True, False, "7", 7.0, None])
def test_check_iot_id_in_payload_rejects_booleans_and_non_ints(bad_id):
    with pytest.raises(
        ValueError,
        match=f"got {type(bad_id).__name__}",
    ):
        check_iot_id_in_payload({"@iot.id": bad_id}, "Thing")
