# test_rate_limiter_flow.py

import asyncio
import time # Added for synchronous sleep
from typing import List, Any # Changed from httpx.Response to Any for responses list

import pytest
import redis
import redis.asyncio as aioredis # type: ignore
from fastapi.testclient import TestClient # Changed import

from config import REDIS_URL, REDIS_KEY_CUSTOM_PREFIX, SCENARIO_CONFIGS #
from main import app # FastAPI app instance #
from redis_setup import load_lua_scripts_to_redis, SCRIPT_SHA_ATTEMPT as GLOBAL_SCRIPT_SHA_ATTEMPT, \
    SCRIPT_SHA_RELEASE as GLOBAL_SCRIPT_SHA_RELEASE #


# --- Test Configuration ---
@pytest.fixture(scope="function", autouse=True)
async def clear_redis_keys_and_ensure_scripts_loaded(): # Still async due to aioredis
    """
    Ensures Redis keys are cleared before each test and scripts are loaded.
    Resets global script SHAs in redis_setup to ensure they are reloaded by the app context.
    """
    global GLOBAL_SCRIPT_SHA_ATTEMPT, GLOBAL_SCRIPT_SHA_RELEASE
    # Reset global SHAs so they are reloaded by the app's lifespan startup logic or RateLimiter
    GLOBAL_SCRIPT_SHA_ATTEMPT = None #
    GLOBAL_SCRIPT_SHA_RELEASE = None #

    redis_client = None
    try:
        redis_client = aioredis.from_url(REDIS_URL, decode_responses=True) #

        attempt_sha, release_sha = await load_lua_scripts_to_redis(redis_client) #
        if not attempt_sha or not release_sha:
            pytest.fail("Test fixture: Critical - Failed to load Lua scripts into Redis directly in fixture.") #
        GLOBAL_SCRIPT_SHA_ATTEMPT = attempt_sha #
        GLOBAL_SCRIPT_SHA_RELEASE = release_sha #

        keys_to_reset = [f"{REDIS_KEY_CUSTOM_PREFIX}{scenario_id}" for scenario_id in SCENARIO_CONFIGS.keys()] #
        if keys_to_reset:
            await redis_client.delete(*keys_to_reset) #

    except redis.exceptions.ConnectionError as e:
        pytest.fail(f"Test fixture: Redis connection failed: {e}. Is Redis running at {REDIS_URL}?") #
    except Exception as e:
        pytest.fail(f"Test fixture: Error during setup: {e}") #
    finally:
        if redis_client:
            await redis_client.close() #


@pytest.fixture(scope="function")
def client() -> TestClient: # Changed fixture name and type
    """Provides a TestClient for the FastAPI app."""
    # The app's lifespan (including Redis init and script loading) will be triggered here
    # when the TestClient is instantiated if app is passed directly.
    with TestClient(app) as c:
        # Brief pause to allow lifespan to complete startup tasks if any are substantial.
        # For TestClient, lifespan usually runs on first request or instantiation.
        # This was 0.2, reduced to 0.1 as lifespan should be efficient
        time.sleep(0.1)
        yield c


def make_requests(client: TestClient, scenario_id: str, num_requests: int,
                  prompt_prefix: str = "test", stream: bool = False) -> List[Any]: # Changed from httpx.Response
    """Helper function to make multiple synchronous requests."""
    responses = []
    for i in range(num_requests):
        try:
            response = client.post("/gateway/infer", #
                                   json={"scenario_id": scenario_id, "user_prompt": f"{prompt_prefix}_{i}", #
                                         "stream": stream}, #
                                   timeout=20.0) #
            responses.append(response)
        except Exception as e: # Catch potential exceptions during request
            print(f"Warning: Request {i} for scenario {scenario_id} resulted in an exception: {e}") #
            responses.append(e) # Append exception to be handled by analyze_responses or fail test

    return responses


def analyze_responses(responses: List[Any], expected_success_min: int, expected_success_max: int, # Changed type hint
                      expected_original_id: str, expected_effective_id_own: str,
                      expected_effective_id_overflow: str = None,
                      expect_all_200: bool = False):
    """Analyzes responses for success counts and effective scenario IDs."""

    # Separate actual responses from exceptions
    actual_responses = [r for r in responses if not isinstance(r, Exception)]
    exceptions = [r for r in responses if isinstance(r, Exception)]

    if exceptions:
        exception_messages = "; ".join(str(e) for e in exceptions)
        pytest.fail(f"Encountered exceptions during requests for {expected_original_id}: {exception_messages}")


    if expect_all_200: #
        for r in actual_responses:
            assert r.status_code == 200, f"Expected all responses to be 200 OK for {expected_original_id} (raise_on_limit:False), but got {r.status_code} for {r.url}. Response: {r.text}" #
        successful_responses = actual_responses #
        rate_limited_responses = [] #
    else: #
        successful_responses = [r for r in actual_responses if r.status_code == 200] #
        rate_limited_responses = [r for r in actual_responses if r.status_code == 429] #

        assert expected_success_min <= len(successful_responses) <= expected_success_max, \
            f"Expected {expected_success_min}-{expected_success_max} successful (200 OK) requests for {expected_original_id}, got {len(successful_responses)}. Total actual responses: {len(actual_responses)}" #

        if len(successful_responses) < len(actual_responses): # Some were not 200 OK #
            assert len(successful_responses) + len(rate_limited_responses) == len(actual_responses), \
                f"Mismatch in response types for {expected_original_id}. Success (200): {len(successful_responses)}, RateLimited (429): {len(rate_limited_responses)}, Total actual responses: {len(actual_responses)}" #

    # Common validation for successful data (for 200 OK responses)
    for res in successful_responses: # Only check JSON for actual 200 OKs #
        if res.status_code == 200: #
            try:
                data = res.json() #
            except Exception as e:
                pytest.fail(
                    f"Failed to parse JSON from 200 OK response for {expected_original_id}: {res.text}. Error: {e}") #

            assert data["original_scenario_id"] == expected_original_id #
            if expected_effective_id_overflow: # Used if scenario could overflow #
                assert data["effective_scenario_id"] in [expected_effective_id_own, expected_effective_id_overflow] #
            else: # Used if scenario does not overflow or overflow target is self #
                assert data["effective_scenario_id"] == expected_effective_id_own #

    return successful_responses, rate_limited_responses


# --- Test Cases ---
# Note: Concurrency is now simulated by rapid sequential requests with TestClient.
# The server processes them one by one, but the rate limiting logic (Redis counters)
# should still behave as expected across these calls.

def test_scenario_s1_limits(client: TestClient): # Changed async_client to client, removed async
    """Tests S1: min 20, extra 20 (can borrow from S2), overflows to S2. Max S1 can use = 20 (own) + 20 (from S2's min) = 40.""" #
    num_requests_to_hit_limit = SCENARIO_CONFIGS["S1"]["min"] + SCENARIO_CONFIGS["S2"]["min"] # 20 + 20 = 40 #
    num_requests_over_limit = num_requests_to_hit_limit + 5 #

    responses = make_requests(client, "S1", num_requests_over_limit) # Removed await

    successful_responses, _ = analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit, #
        expected_success_max=num_requests_to_hit_limit, #
        expected_original_id="S1", #
        expected_effective_id_own="S1", #
        expected_effective_id_overflow="S2"  # S1 can effectively use S2's capacity #
    )

    s1_as_s1_count = 0 # Used S1's own min capacity #
    s1_as_s2_count = 0 # Used S2's capacity via overflow #
    for r in successful_responses:
        data = r.json() #
        if data["effective_scenario_id"] == "S1": #
            s1_as_s1_count += 1 #
        elif data["effective_scenario_id"] == "S2":  # This means S1 borrowed from S2 #
            s1_as_s2_count += 1 #

    assert s1_as_s1_count <= SCENARIO_CONFIGS["S1"]["min"]  # Max 20 from S1's own #
    assert s1_as_s2_count <= SCENARIO_CONFIGS["S2"]["min"]  # Max 20 borrowed from S2's min #
    assert s1_as_s1_count + s1_as_s2_count == num_requests_to_hit_limit #


def test_scenario_s2_limits(client: TestClient): # Changed
    """Tests S2: min 20, extra 20 (but no overflow_to_scenario). Effective max = 20 (its own min).""" #
    num_requests_to_hit_limit = SCENARIO_CONFIGS["S2"]["min"]  # 20 #
    num_requests_over_limit = num_requests_to_hit_limit + 5 #

    responses = make_requests(client, "S2", num_requests_over_limit) # Changed
    analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit, #
        expected_success_max=num_requests_to_hit_limit, #
        expected_original_id="S2", #
        expected_effective_id_own="S2"  # Does not overflow #
    )


def test_scenario_s3_limits(client: TestClient): # Changed
    """Tests S3: min 5, extra 60 (can borrow from S2), overflows to S2. Max S3 can use = 5 (own) + 20 (from S2's min) = 25.""" #
    # S2: {"min": 20, "extra": 20} -> S2 lends from its min (20). #
    num_requests_to_hit_limit = SCENARIO_CONFIGS["S3"]["min"] + SCENARIO_CONFIGS["S2"]["min"]  # 5 + 20 = 25 #
    num_requests_over_limit = num_requests_to_hit_limit + 5 #

    responses = make_requests(client, "S3", num_requests_over_limit) # Changed
    successful_responses, _ = analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit, #
        expected_success_max=num_requests_to_hit_limit, #
        expected_original_id="S3", #
        expected_effective_id_own="S3", #
        expected_effective_id_overflow="S2" #
    )
    s3_as_s3_count = 0 #
    s3_as_s2_count = 0 #
    for r in successful_responses:
        data = r.json() #
        if data["effective_scenario_id"] == "S3": #
            s3_as_s3_count += 1 #
        elif data["effective_scenario_id"] == "S2": #
            s3_as_s2_count += 1 #

    assert s3_as_s3_count <= SCENARIO_CONFIGS["S3"]["min"] #
    assert s3_as_s2_count <= SCENARIO_CONFIGS["S2"]["min"]  # S3 can borrow up to S2's min #
    assert s3_as_s3_count + s3_as_s2_count == num_requests_to_hit_limit #


def test_scenario_s4_limits(client: TestClient): # Changed
    """Tests S4: min 0, extra 10 (no overflow_to_scenario). Effective max = 0.""" #
    responses = make_requests(client, "S4", 5) # Changed #
    analyze_responses(
        responses,
        expected_success_min=0, #
        expected_success_max=0, #
        expected_original_id="S4", #
        expected_effective_id_own="S4" #
    )
    actual_responses = [r for r in responses if not isinstance(r, Exception)]
    assert all(r.status_code == 429 for r in actual_responses) #


def test_scenario_s5_limits_proceed_on_limit(client: TestClient): # Changed
    """
    Tests S5: min 10, extra 10 (unused for own capacity), raise_on_limit: False.
    Effective max acquireable slots = 10 (its own min).
    Requests beyond 10 should proceed (HTTP 200) but indicate limit was hit via 'acquisition_status'.
    """
    scenario_id = "S5" #
    config_s5 = SCENARIO_CONFIGS[scenario_id] #
    assert not config_s5.get("raise_on_limit", True), "S5 must have raise_on_limit: False for this test" #

    min_s5 = config_s5["min"]  # 10 #
    num_requests_total = min_s5 + 5  # 15 requests #

    responses = make_requests(client, scenario_id, num_requests_total) # Changed

    # With raise_on_limit: False, all requests should return HTTP 200
    analyze_responses(
        responses,
        expected_success_min=num_requests_total,  # All are 200 #
        expected_success_max=num_requests_total,  # All are 200 #
        expected_original_id=scenario_id, #
        expected_effective_id_own=scenario_id,  # No overflow, effective is self #
        expect_all_200=True #
    )

    acquired_count = 0 #
    limit_hit_proceed_count = 0 #

    actual_responses = [r for r in responses if not isinstance(r, Exception) and r.status_code == 200]

    for res in actual_responses: # All responses are successful_responses here
        data = res.json() #
        assert data["original_scenario_id"] == scenario_id #
        assert data["effective_scenario_id"] == scenario_id #

        status = data.get("acquisition_status") #
        if status == "acquired": #
            acquired_count += 1 #
        elif status == "limit_reached_not_raised": #
            limit_hit_proceed_count += 1 #
        else:
            pytest.fail(f"Unexpected acquisition_status: '{status}' for S5. Response: {data}") #

    assert acquired_count == min_s5, \
        f"Expected {min_s5} 'acquired' responses for S5, got {acquired_count}" #
    assert limit_hit_proceed_count == (num_requests_total - min_s5), \
        f"Expected {num_requests_total - min_s5} 'limit_reached_not_raised' responses for S5, got {limit_hit_proceed_count}" #

    # Verify Redis count for S5. After all requests and their background release tasks, it should be 0.
    time.sleep(3)  # Allow ample time for background tasks (releases) to complete #

    redis_sync_conn = None
    try:
        redis_sync_conn = redis.from_url(REDIS_URL, decode_responses=True) # type: ignore #
        s5_key = f"{REDIS_KEY_CUSTOM_PREFIX}{scenario_id}" #
        s5_redis_count = int(redis_sync_conn.get(s5_key) or 0)  # type: ignore #
        assert s5_redis_count == 0, \
            f"Redis count for {s5_key} should be 0 after all acquired requests are released, but got {s5_redis_count}." #
    finally:
        if redis_sync_conn:
            redis_sync_conn.close() #


def test_invalid_scenario_id(client: TestClient): # Changed
    """Tests request with an invalid scenario ID.""" #
    response = client.post("/gateway/infer", #
                                       json={"scenario_id": "S_INVALID", "user_prompt": "test_invalid"}) #
    assert response.status_code == 400 #
    assert "invalid or missing" in response.json()["detail"].lower() #


def test_s1_and_s3_competing_for_s2_capacity(client: TestClient): # Changed
    """
    Tests interaction: S1 and S3 try to overflow to S2. S2 has min: 20.
    S2 does not use its 'extra' for lending as it can't overflow itself.
    """
    s2_min_capacity = SCENARIO_CONFIGS["S2"]["min"]  # 20 #

    # Step 1: Concurrently fill S2's min capacity using S1 (which overflows to S2)
    # S1 has min 20. It will use its own 20, then try to borrow 20 from S2.
    # We send 20 requests for S1; these should use S1's own 'min'.
    print("Phase 1: Saturating S1's own 'min' capacity...") #
    s1_phase1_responses = make_requests(client, "S1", SCENARIO_CONFIGS["S1"]["min"], # Changed #
                                                               prompt_prefix="s1_phase1") #
    s1_phase1_successful = [r for r in s1_phase1_responses if
                            not isinstance(r, Exception) and r.status_code == 200 and r.json()["effective_scenario_id"] == "S1"] #
    assert len(s1_phase1_successful) == SCENARIO_CONFIGS["S1"][ #
        "min"], f"Failed to fill S1's own min capacity. Got {len(s1_phase1_successful)}" #

    # Step 2: Now send more S1 requests to make S1 borrow from S2, filling S2's lendable (min) capacity.
    # S1 will attempt to borrow up to its 'extra' (20) from S2. S2 will lend up to its 'min' (20).
    print(f"Phase 2: S1 attempting to borrow {s2_min_capacity} from S2...") #
    s1_phase2_responses = make_requests(client, "S1", s2_min_capacity, # Changed #
                                                               prompt_prefix="s1_phase2_borrow") #
    s1_phase2_borrowed_from_s2 = [r for r in s1_phase2_responses if
                                  not isinstance(r, Exception) and r.status_code == 200 and r.json()["effective_scenario_id"] == "S2"] #
    assert len(s1_phase2_borrowed_from_s2) == s2_min_capacity, \
        f"S1 failed to borrow {s2_min_capacity} slots from S2. Borrowed {len(s1_phase2_borrowed_from_s2)}." #

    # At this point: S1 has used its 20 'min'. S2 has lent its 20 'min' to S1. S2 should be full for borrowing.

    # Step 3: Try S3 (min 5, extra 60, overflows to S2)
    # S3 should only be able_to use its own 'min' (5) because S2 is now full for lending.
    print("Phase 3: Testing S3 after S1 has utilized S2's borrowable capacity...") #
    s3_requests_after_s2_full = make_requests(client, "S3", # Changed #
                                                                     SCENARIO_CONFIGS["S3"]["min"] + 5, #
                                                                     prompt_prefix="s3_after_s2_full") #

    s3_successful_responses = [r for r in s3_requests_after_s2_full if not isinstance(r, Exception) and r.status_code == 200] #
    s3_using_own_min_count = 0 #
    s3_using_s2_count = 0 #

    for r in s3_successful_responses:
        data = r.json() #
        assert data["original_scenario_id"] == "S3" #
        if data["effective_scenario_id"] == "S3": #
            s3_using_own_min_count += 1 #
        elif data["effective_scenario_id"] == "S2": #
            s3_using_s2_count += 1 #

    assert s3_using_own_min_count <= SCENARIO_CONFIGS["S3"]["min"], \
        f"S3 should use at most its own min ({SCENARIO_CONFIGS['S3']['min']}) when S2 is full. Got {s3_using_own_min_count} using S3." #
    assert s3_using_s2_count == 0, \
        f"S3 should not be able to borrow from S2 as S2 is full. Got {s3_using_s2_count} borrowing from S2." #
    assert len(s3_successful_responses) == SCENARIO_CONFIGS["S3"]["min"], \
        f"S3 should only get {SCENARIO_CONFIGS['S3']['min']} successful requests (its own min). Got {len(s3_successful_responses)}" #

    # Step 4: Try more S1 requests. S1 should also be limited to its own capacity (already full)
    # and unable to borrow further from S2.
    print("Phase 4: Testing S1 again after S2 is full...") #
    s1_requests_after_s2_full = make_requests(client, "S1", 5, # Changed #
                                                                     prompt_prefix="s1_after_s2_full_again") #
    s1_successful_again_count = sum(1 for r in s1_requests_after_s2_full if not isinstance(r, Exception) and r.status_code == 200) #

    assert s1_successful_again_count == 0, \
        f"S1 should not get any more successful slots as its own min is full and S2 is full for borrowing. Got {s1_successful_again_count}" #

    # Clean up by releasing all holds (implicitly done by background tasks finishing, wait for them)
    time.sleep(5)  # Wait for all background release tasks from all phases #
    redis_sync_conn = None
    try:
        redis_sync_conn = redis.from_url(REDIS_URL, decode_responses=True) # type: ignore #
        s1_key = f"{REDIS_KEY_CUSTOM_PREFIX}S1" #
        s2_key = f"{REDIS_KEY_CUSTOM_PREFIX}S2" #
        s3_key = f"{REDIS_KEY_CUSTOM_PREFIX}S3" #
        assert (redis_sync_conn.get(s1_key) or "0") == "0"  # type: ignore #
        assert (redis_sync_conn.get(s2_key) or "0") == "0"  # type: ignore #
        assert (redis_sync_conn.get(s3_key) or "0") == "0"  # type: ignore #
    finally:
        if redis_sync_conn:
            redis_sync_conn.close() #