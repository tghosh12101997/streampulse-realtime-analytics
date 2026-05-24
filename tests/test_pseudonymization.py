from services.stream_consumer.pseudonymization import pseudonymize_user_id


def test_pseudonymization_is_stable():
    assert pseudonymize_user_id("user_1") == pseudonymize_user_id("user_1")


def test_pseudonymization_hides_original_value():
    value = pseudonymize_user_id("user_1")
    assert value != "user_1"
    assert len(value) == 64
