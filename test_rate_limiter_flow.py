# test_rate_limiter_flow.py

import asyncio
import time
import os  # For file operations
import json  # For writing test config
from typing import List, Any, Dict

import pytest
import redis
import redis.asyncio as aioredis
from fastapi.testclient import TestClient

# Updated import: Use accessor functions
from config import get_redis_url, get_redis_key_custom_prefix, get_scenario_configs, _get_effective_config_path, \
    DEFAULT_CONFIG
from main import app
from redis_setup import load_lua_scripts_to_redis, SCRIPT_SHA_ATTEMPT as GLOBAL_SCRIPT_SHA_ATTEMPT, \
    SCRIPT_SHA_RELEASE as GLOBAL_SCRIPT_SHA_RELEASE

# --- Test Configuration ---

# Path to the config file used by tests. Resolved by _get_effective_config_path.
TEST_CONFIG_PATH = _get_effective_config_path()


def write_test_config(config_data: Dict[str, Any]):
    """Writes the given data to the test config file."""
    # Ensure the directory exists
    os.makedirs(os.path.dirname(TEST_CONFIG_PATH), exist_ok=True)
    with open(TEST_CONFIG_PATH, 'w') as f:
        json.dump(config_data, f, indent=2)
    # Give a very short time for file system to update mtime, and for config module to pick it up on next call
    time.sleep(0.05)


@pytest.fixture(scope="function", autouse=True)
async def manage_test_config_and_redis():
    """
    Writes a default config before each test, clears Redis, and ensures scripts are loaded.
    Resets global script SHAs in redis_setup.
    """
    global GLOBAL_SCRIPT_SHA_ATTEMPT, GLOBAL_SCRIPT_SHA_RELEASE

    # Write a clean, default config before each test
    write_test_config(DEFAULT_CONFIG.copy())  # Use the same default as in config.py

    GLOBAL_SCRIPT_SHA_ATTEMPT = None
    GLOBAL_SCRIPT_SHA_RELEASE = None

    redis_client = None
    try:
        # Use accessor for Redis URL
        current_redis_url = get_redis_url()  # This will load config if changed
        redis_client = aioredis.from_url(current_redis_url, decode_responses=True)

        attempt_sha, release_sha = await load_lua_scripts_to_redis(redis_client)
        if not attempt_sha or not release_sha:
            pytest.fail("Test fixture: Critical - Failed to load Lua scripts into Redis directly in fixture.")
        GLOBAL_SCRIPT_SHA_ATTEMPT = attempt_sha
        GLOBAL_SCRIPT_SHA_RELEASE = release_sha

        # Use accessors for config
        scenario_configs = get_scenario_configs()  # This will load config if changed
        redis_prefix = get_redis_key_custom_prefix()  # This will load config if changed
        keys_to_reset = [f"{redis_prefix}{scenario_id}" for scenario_id in scenario_configs.keys()]
        if keys_to_reset:
            await redis_client.delete(*keys_to_reset)

    except redis.exceptions.ConnectionError as e:
        pytest.fail(f"Test fixture: Redis connection failed: {e}. Is Redis running at {get_redis_url()}?")
    except Exception as e:
        pytest.fail(f"Test fixture: Error during setup: {e}")
    finally:
        if redis_client:
            await redis_client.close()

    yield  # Test runs here

    # Clean up: optionally restore a very basic config or delete the test config file
    # For now, just ensure next test gets a fresh DEFAULT_CONFIG
    # os.remove(TEST_CONFIG_PATH) # If you want to remove it after each test


@pytest.fixture(scope="function")
def client() -> TestClient:
    with TestClient(app) as c:
        time.sleep(0.1)  # Allow app lifespan to complete
        yield c


def make_requests(client: TestClient, scenario_id: str, num_requests: int,
                  prompt_prefix: str = "test", stream: bool = False) -> List[Any]:
    responses = []
    for i in range(num_requests):
        try:
            response = client.post("/gateway/infer",
                                   json={"scenario_id": scenario_id, "user_prompt": f"{prompt_prefix}_{i}",
                                         "stream": stream},
                                   timeout=20.0)
            responses.append(response)
        except Exception as e:
            print(f"Warning: Request {i} for scenario {scenario_id} resulted in an exception: {e}")
            responses.append(e)
        time.sleep(0.01)  # Small delay between requests
    return responses


def analyze_responses(responses: List[Any], expected_success_min: int, expected_success_max: int,
                      expected_original_id: str, expected_effective_id_own: str,
                      expected_effective_id_overflow: str = None,
                      expect_all_200: bool = False):
    actual_responses = [r for r in responses if not isinstance(r, Exception)]
    exceptions = [r for r in responses if isinstance(r, Exception)]

    if exceptions:
        exception_messages = "; ".join(str(e) for e in exceptions)
        pytest.fail(f"Encountered exceptions during requests for {expected_original_id}: {exception_messages}")

    if expect_all_200:
        for r in actual_responses:
            assert r.status_code == 200, f"Expected all responses to be 200 OK for {expected_original_id} (raise_on_limit:False), but got {r.status_code} for {r.url}. Response: {r.text}"
        successful_responses = actual_responses
        rate_limited_responses = []
    else:
        successful_responses = [r for r in actual_responses if r.status_code == 200]
        rate_limited_responses = [r for r in actual_responses if r.status_code == 429]

        assert expected_success_min <= len(successful_responses) <= expected_success_max, \
            f"Expected {expected_success_min}-{expected_success_max} successful (200 OK) requests for {expected_original_id}, got {len(successful_responses)}. Total actual responses: {len(actual_responses)}"

        if len(successful_responses) < len(actual_responses):
            assert len(successful_responses) + len(rate_limited_responses) == len(actual_responses), \
                f"Mismatch in response types for {expected_original_id}. Success (200): {len(successful_responses)}, RateLimited (429): {len(rate_limited_responses)}, Total actual responses: {len(actual_responses)}"

    for res in successful_responses:
        if res.status_code == 200:
            try:
                data = res.json()
            except Exception as e:
                pytest.fail(
                    f"Failed to parse JSON from 200 OK response for {expected_original_id}: {res.text}. Error: {e}")

            assert data["original_scenario_id"] == expected_original_id
            if expected_effective_id_overflow:
                assert data["effective_scenario_id"] in [expected_effective_id_own, expected_effective_id_overflow]
            else:
                assert data["effective_scenario_id"] == expected_effective_id_own
    return successful_responses, rate_limited_responses


# --- Test Cases ---

def test_scenario_s1_limits(client: TestClient):
    scenario_id = "S1"
    # Config accessors will get the latest (default) config written by the fixture
    config_s1 = get_scenario_configs()[scenario_id]
    config_s2 = get_scenario_configs()[config_s1["overflow_to_scenario"]]

    assert not config_s1.get("raise_on_limit", True), "S1 must have raise_on_limit: False for this test"

    expected_acquired_slots = config_s1["min"] + min(config_s1["extra"], config_s2["min"])
    num_total_requests = expected_acquired_slots + 5

    responses = make_requests(client, scenario_id, num_total_requests)
    analyze_responses(
        responses,
        expected_success_min=num_total_requests,
        expected_success_max=num_total_requests,
        expected_original_id=scenario_id,
        expected_effective_id_own=scenario_id,
        expected_effective_id_overflow=config_s1["overflow_to_scenario"],
        expect_all_200=True
    )

    acquired_count = 0
    limit_hit_proceed_count = 0
    s1_as_s1_count = 0
    s1_as_s2_count = 0
    actual_responses = [r for r in responses if not isinstance(r, Exception) and r.status_code == 200]

    for res in actual_responses:
        data = res.json()
        assert data["original_scenario_id"] == scenario_id
        status = data.get("acquisition_status")
        effective_id = data.get("effective_scenario_id")

        if status == "acquired":
            acquired_count += 1
            if effective_id == scenario_id:
                s1_as_s1_count += 1
            elif effective_id == config_s1["overflow_to_scenario"]:
                s1_as_s2_count += 1
            else:
                pytest.fail(
                    f"Unexpected effective_scenario_id '{effective_id}' for S1 'acquired' status. Response: {data}")
        elif status == "limit_reached_not_raised":
            limit_hit_proceed_count += 1
            assert effective_id == scenario_id, f"Effective ID for 'limit_reached_not_raised' should be original ID '{scenario_id}', got '{effective_id}'"
        else:
            pytest.fail(f"Unexpected acquisition_status: '{status}' for S1. Response: {data}")

    assert acquired_count == expected_acquired_slots
    assert limit_hit_proceed_count == (num_total_requests - expected_acquired_slots)
    assert s1_as_s1_count <= config_s1["min"]
    assert s1_as_s2_count <= min(config_s1["extra"], config_s2["min"])
    assert s1_as_s1_count + s1_as_s2_count == expected_acquired_slots

    time.sleep(3)  # Allow for releases

    redis_sync_conn = None
    try:
        redis_sync_conn = redis.from_url(get_redis_url(), decode_responses=True)  # type: ignore
        s1_key = f"{get_redis_key_custom_prefix()}{scenario_id}"
        s2_key = f"{get_redis_key_custom_prefix()}{config_s1['overflow_to_scenario']}"
        s1_redis_count = int(redis_sync_conn.get(s1_key) or 0)  # type: ignore
        s2_redis_count = int(redis_sync_conn.get(s2_key) or 0)  # type: ignore
        assert s1_redis_count == 0
        assert s2_redis_count == 0
    finally:
        if redis_sync_conn:
            redis_sync_conn.close()


def test_scenario_s2_limits(client: TestClient):
    num_requests_to_hit_limit = get_scenario_configs()["S2"]["min"]
    num_requests_over_limit = num_requests_to_hit_limit + 5

    responses = make_requests(client, "S2", num_requests_over_limit)
    analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit,
        expected_success_max=num_requests_to_hit_limit,
        expected_original_id="S2",
        expected_effective_id_own="S2"
    )


def test_scenario_s3_limits(client: TestClient):
    s3_config = get_scenario_configs()["S3"]
    s2_config = get_scenario_configs()[s3_config["overflow_to_scenario"]]  # S2

    # S3 can borrow up to its 'extra' from S2's 'min'
    # However, the Lua script logic implies S2 cannot lend its 'extra'.
    # S2's 'min' is the borrowable amount.
    borrowable_from_s2 = min(s3_config["extra"], s2_config["min"])
    num_requests_to_hit_limit = s3_config["min"] + borrowable_from_s2  # 5 + min(10, 20) = 15 with default S3 extra 10
    # S3 extra 10 (from default config file), S2 min 20. So min(10,20)=10. 5+10=15
    # Original test had S3 extra: 60, so 5 + min(60,20) = 25.
    # The default S3 has extra:10, overflow_to_scenario:S2
    # The default S2 has min:20
    # So, S3 can use its 5. S3 can borrow 10 from S2. Total 15.

    num_requests_over_limit = num_requests_to_hit_limit + 5

    responses = make_requests(client, "S3", num_requests_over_limit)
    successful_responses, _ = analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit,
        expected_success_max=num_requests_to_hit_limit,
        expected_original_id="S3",
        expected_effective_id_own="S3",
        expected_effective_id_overflow="S2"
    )
    s3_as_s3_count = 0
    s3_as_s2_count = 0
    for r in successful_responses:
        data = r.json()
        if data["effective_scenario_id"] == "S3":
            s3_as_s3_count += 1
        elif data["effective_scenario_id"] == "S2":
            s3_as_s2_count += 1

    assert s3_as_s3_count <= s3_config["min"]
    assert s3_as_s2_count <= borrowable_from_s2
    assert s3_as_s3_count + s3_as_s2_count == num_requests_to_hit_limit


def test_scenario_s4_limits(client: TestClient):
    responses = make_requests(client, "S4", 5)
    analyze_responses(
        responses,
        expected_success_min=0,
        expected_success_max=0,
        expected_original_id="S4",
        expected_effective_id_own="S4"
    )
    actual_responses = [r for r in responses if not isinstance(r, Exception)]
    assert all(r.status_code == 429 for r in actual_responses)


def test_scenario_s5_limits_proceed_on_limit(client: TestClient):
    scenario_id = "S5"
    config_s5 = get_scenario_configs()[scenario_id]
    assert not config_s5.get("raise_on_limit", True), "S5 must have raise_on_limit: False for this test"

    min_s5 = config_s5["min"]
    num_requests_total = min_s5 + 5

    responses = make_requests(client, scenario_id, num_requests_total)
    analyze_responses(
        responses,
        expected_success_min=num_requests_total,
        expected_success_max=num_requests_total,
        expected_original_id=scenario_id,
        expected_effective_id_own=scenario_id,
        expect_all_200=True
    )

    acquired_count = 0
    limit_hit_proceed_count = 0
    actual_responses = [r for r in responses if not isinstance(r, Exception) and r.status_code == 200]

    for res in actual_responses:
        data = res.json()
        assert data["original_scenario_id"] == scenario_id
        assert data["effective_scenario_id"] == scenario_id
        status = data.get("acquisition_status")
        if status == "acquired":
            acquired_count += 1
        elif status == "limit_reached_not_raised":
            limit_hit_proceed_count += 1
        else:
            pytest.fail(f"Unexpected acquisition_status: '{status}' for S5. Response: {data}")

    assert acquired_count == min_s5
    assert limit_hit_proceed_count == (num_requests_total - min_s5)

    time.sleep(3)
    redis_sync_conn = None
    try:
        redis_sync_conn = redis.from_url(get_redis_url(), decode_responses=True)  # type: ignore
        s5_key = f"{get_redis_key_custom_prefix()}{scenario_id}"
        s5_redis_count = int(redis_sync_conn.get(s5_key) or 0)  # type: ignore
        assert s5_redis_count == 0
    finally:
        if redis_sync_conn:
            redis_sync_conn.close()


def test_invalid_scenario_id(client: TestClient):
    response = client.post("/gateway/infer",
                           json={"scenario_id": "S_INVALID", "user_prompt": "test_invalid"})
    assert response.status_code == 400
    assert "invalid or missing" in response.json()["detail"].lower()


def test_s1_and_s3_competing_for_s2_capacity(client: TestClient):
    s1_config = get_scenario_configs()["S1"]
    s2_config = get_scenario_configs()["S2"]
    s3_config = get_scenario_configs()["S3"]

    s2_min_capacity = s2_config["min"]  # 20

    # Phase 1: Saturate S1's own 'min' capacity
    print("Phase 1: Saturating S1's own 'min' capacity...")
    s1_phase1_responses = make_requests(client, "S1", s1_config["min"], prompt_prefix="s1_phase1")
    s1_phase1_successful = [r for r in s1_phase1_responses if
                            not isinstance(r, Exception) and r.status_code == 200 and r.json()[
                                "effective_scenario_id"] == "S1" and r.json()["acquisition_status"] == "acquired"]
    assert len(s1_phase1_successful) == s1_config["min"]

    # Phase 2: S1 borrows from S2, filling S2's lendable (min) capacity.
    # S1 can borrow min(S1_extra, S2_min)
    s1_can_borrow_from_s2 = min(s1_config["extra"], s2_config["min"])  # min(20, 20) = 20
    print(f"Phase 2: S1 attempting to borrow {s1_can_borrow_from_s2} from S2...")
    s1_phase2_responses = make_requests(client, "S1", s1_can_borrow_from_s2, prompt_prefix="s1_phase2_borrow")
    s1_phase2_borrowed_from_s2 = [r for r in s1_phase2_responses if
                                  not isinstance(r, Exception) and r.status_code == 200 and r.json()[
                                      "effective_scenario_id"] == "S2" and r.json()["acquisition_status"] == "acquired"]
    assert len(s1_phase2_borrowed_from_s2) == s1_can_borrow_from_s2

    # At this point, S2 has lent s1_can_borrow_from_s2 slots (20 slots).
    # S2's lendable capacity (its min) is now fully utilized by S1.

    # Phase 3: Test S3 after S1 has utilized S2's borrowable capacity.
    # S3 should only be able to use its own 'min' (5) because S2 is full for lending.
    print("Phase 3: Testing S3 after S1 has utilized S2's borrowable capacity...")
    s3_requests_after_s2_full = make_requests(client, "S3", s3_config["min"] + 5, prompt_prefix="s3_after_s2_full")

    s3_successful_responses = [r for r in s3_requests_after_s2_full if
                               not isinstance(r, Exception) and r.status_code == 200]
    s3_using_own_min_count = 0
    s3_using_s2_count = 0

    for r in s3_successful_responses:
        data = r.json()
        assert data["original_scenario_id"] == "S3"
        if data["acquisition_status"] == "acquired":
            if data["effective_scenario_id"] == "S3":
                s3_using_own_min_count += 1
            elif data["effective_scenario_id"] == "S2":
                s3_using_s2_count += 1

    assert s3_using_own_min_count <= s3_config["min"]
    assert s3_using_s2_count == 0  # S2 should be full for lending
    total_s3_acquired = s3_using_own_min_count + s3_using_s2_count
    assert total_s3_acquired == s3_config["min"]

    # Phase 4: Test S1 again. Should be 'limit_reached_not_raised'.
    print("Phase 4: Testing S1 again after S2 is full...")
    s1_requests_after_s2_full = make_requests(client, "S1", 5, prompt_prefix="s1_after_s2_full_again")
    s1_acquired_again_count = 0
    s1_limit_reached_again_count = 0
    for r in s1_requests_after_s2_full:
        if not isinstance(r, Exception) and r.status_code == 200:
            data = r.json()
            if data["acquisition_status"] == "acquired":
                s1_acquired_again_count += 1
            elif data["acquisition_status"] == "limit_reached_not_raised":
                s1_limit_reached_again_count += 1

    assert s1_acquired_again_count == 0
    assert s1_limit_reached_again_count == 5

    time.sleep(6)
    redis_sync_conn = None
    try:
        redis_sync_conn = redis.from_url(get_redis_url(), decode_responses=True)  # type: ignore
        redis_prefix = get_redis_key_custom_prefix()
        s1_key, s2_key, s3_key = f"{redis_prefix}S1", f"{redis_prefix}S2", f"{redis_prefix}S3"
        assert (redis_sync_conn.get(s1_key) or "0") == "0"  # type: ignore
        assert (redis_sync_conn.get(s2_key) or "0") == "0"  # type: ignore
        assert (redis_sync_conn.get(s3_key) or "0") == "0"  # type: ignore
    finally:
        if redis_sync_conn:
            redis_sync_conn.close()


def test_config_hot_reload(client: TestClient):
    """Tests if changes to config.json are picked up."""
    scenario_id = "S4"
    original_s1_min = get_scenario_configs()[scenario_id]["min"]  # Should be 20 from DEFAULT_CONFIG

    # Make one successful request with original config
    response1 = client.post("/gateway/infer", json={"scenario_id": scenario_id, "user_prompt": "hotreload_test1"})
    assert response1.status_code == 200
    data1 = response1.json()
    assert data1["acquisition_status"] == "acquired"

    # Modify config.json on the fly: Change S1's min to 0, making it always try to overflow or hit limit
    new_config_data = DEFAULT_CONFIG.copy()  # Start with a fresh copy of defaults
    new_config_data["SCENARIO_CONFIGS"][scenario_id]["min"] = 0
    new_config_data["SCENARIO_CONFIGS"][scenario_id]["extra"] = 0  # Also remove extra to simplify
    new_config_data["SCENARIO_CONFIGS"][scenario_id]["raise_on_limit"] = True  # Change to True to see 429

    write_test_config(new_config_data)

    # Allow a moment for the config to be reloaded on the next accessor call
    # The `load_config_if_changed` is called by accessors which are used by RateLimiter
    # The `write_test_config` already includes a small sleep.

    # Make requests for S1. Now it should have min=0, extra=0, raise_on_limit=True
    # So, it should immediately hit the limit and raise 429 if it cannot overflow to S2 (S2 has min 20)
    # If S1 min=0, extra=0, it won't use its own, won't borrow.
    # The Lua script: if current_scenario_val (0) < scenario_min (0) is false.
    # No overflow target defined for S1 in terms of its *own* extra being used for *itself*.
    # The "extra" in S1 is for borrowing *from* S2.
    # If S1 min=0, extra (to borrow) = 20 (from default), overflow to S2.
    # It will try to borrow from S2. Let's make S2 full first, or simpler, make S1 not overflow for this sub-test.

    new_config_data["SCENARIO_CONFIGS"][scenario_id]["overflow_to_scenario"] = None  # S1 cannot overflow
    write_test_config(new_config_data)

    # Now S1 has min=0, extra=0 (implicitly for itself), no overflow, raise_on_limit=True
    response2 = client.post("/gateway/infer", json={"scenario_id": scenario_id, "user_prompt": "hotreload_test2"})
    assert response2.status_code == 429  # Expecting rate limit as min is 0 and no overflow

    # Restore original config for other tests by letting the fixture handle it
    # (manage_test_config_and_redis will run on next test setup)