from gateway.security import check_admin, extract_key, hash_key


def test_hash_is_stable_and_not_the_raw_key():
    assert hash_key("sk_free_demo") == hash_key("sk_free_demo")
    assert hash_key("sk_free_demo") != "sk_free_demo"
    assert len(hash_key("x")) == 64


def test_extract_key_bearer_and_header():
    assert extract_key({"authorization": "Bearer abc"}) == "abc"
    assert extract_key({"authorization": "bearer  abc "}) == "abc"
    assert extract_key({"x-api-key": "xyz"}) == "xyz"
    assert extract_key({}) is None


def test_admin_token_compare():
    assert check_admin("secret", "secret")
    assert not check_admin("nope", "secret")
    assert not check_admin(None, "secret")
