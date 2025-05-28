# test_rate_limiter_flow.py

import pytest
import asyncio
import httpx  # httpx is now used directly for AsyncClient
import redis
import redis.asyncio as aioredis
from typing import List, Dict, Any

# Import the FastAPI app instance
from main import app  # FastAPI app instance from your main.py
from config import REDIS_URL, REDIS_KEY_CUSTOM_PREFIX, SCENARIO_CONFIGS
from redis_setup import SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE, load_lua_scripts_to_redis


# --- Test Configuration ---
@pytest.fixture(scope="function", autouse=True)
async def clear_redis_keys_and_ensure_scripts_loaded():
    """
    Ensures Redis keys are cleared before each test and scripts are loaded.
    """
    redis_conn = None
    try:
        redis_conn = aioredis.from_url(REDIS_URL, decode_responses=True)

        keys_to_reset = [f"{REDIS_KEY_CUSTOM_PREFIX}{scenario_id}" for scenario_id in SCENARIO_CONFIGS.keys()]
        if keys_to_reset:
            await redis_conn.delete(*keys_to_reset)

        global SCRIPT_SHA_ATTEMPT, SCRIPT_SHA_RELEASE
        SCRIPT_SHA_ATTEMPT = None
        SCRIPT_SHA_RELEASE = None
        attempt_sha, release_sha = await load_lua_scripts_to_redis(redis_conn)
        if not attempt_sha or not release_sha:
            pytest.fail("Test fixture: Failed to load Lua scripts into Redis.")

    except redis.exceptions.ConnectionError as e:
        pytest.fail(f"Test fixture: Redis connection failed: {e}. Is Redis running at {REDIS_URL}?")
    except Exception as e:
        pytest.fail(f"Test fixture: Error during setup: {e}")
    finally:
        if redis_conn:
            await redis_conn.close()


@pytest.fixture(scope="function")
async def async_client() -> httpx.AsyncClient:
    """Provides an httpx.AsyncClient for the FastAPI app."""
    # Correct way to use httpx.AsyncClient with an ASGI app (like FastAPI)
    # is to use an ASGITransport.
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client


async def make_concurrent_requests_async(async_client: httpx.AsyncClient, scenario_id: str, num_requests: int,
                                         prompt_prefix: str = "test") -> List[httpx.Response]:
    """Helper function to make multiple concurrent asynchronous requests."""
    tasks = []
    for i in range(num_requests):
        tasks.append(
            async_client.post("/gateway/infer",
                              json={"scenario_id": scenario_id, "user_prompt": f"{prompt_prefix}_{i}"}, timeout=15.0)
        )

    responses_or_exceptions = await asyncio.gather(*tasks, return_exceptions=True)

    responses = []
    for i, res_or_exc in enumerate(responses_or_exceptions):
        if isinstance(res_or_exc, Exception):
            print(f"Warning: Request {i} for scenario {scenario_id} resulted in an exception: {res_or_exc}")
        elif isinstance(res_or_exc, httpx.Response):
            responses.append(res_or_exc)
        else:
            print(f"Warning: Request {i} for scenario {scenario_id} resulted in an unexpected type: {type(res_or_exc)}")

    return responses


def analyze_responses(responses: List[httpx.Response], expected_success_min: int, expected_success_max: int,
                      expected_original_id: str, expected_effective_id_own: str,
                      expected_effective_id_overflow: str = None):
    """Analyzes responses for success counts and effective scenario IDs."""
    successful_responses = [r for r in responses if r.status_code == 200]
    rate_limited_responses = [r for r in responses if r.status_code == 429]

    assert expected_success_min <= len(successful_responses) <= expected_success_max, \
        f"Expected {expected_success_min}-{expected_success_max} successful requests for {expected_original_id}, got {len(successful_responses)}. Total responses: {len(responses)}"

    if len(successful_responses) < len(responses):
        assert len(successful_responses) + len(rate_limited_responses) == len(responses), \
            f"Mismatch in response types for {expected_original_id}. Success: {len(successful_responses)}, 429: {len(rate_limited_responses)}, Total processed responses: {len(responses)}"

    for res in successful_responses:
        data = res.json()
        assert data["original_scenario_id"] == expected_original_id

        if expected_effective_id_overflow:
            assert data["effective_scenario_id"] in [expected_effective_id_own, expected_effective_id_overflow]
        else:
            assert data["effective_scenario_id"] == expected_effective_id_own

    return successful_responses, rate_limited_responses


@pytest.mark.asyncio
async def test_scenario_s1_limits(async_client: httpx.AsyncClient):
    """Tests S1: min 20, extra 20, overflows to S2. Effective max = 40."""
    num_requests_to_hit_limit = 40
    num_requests_over_limit = num_requests_to_hit_limit + 5

    responses = await make_concurrent_requests_async(async_client, "S1", num_requests_over_limit)

    successful_responses, _ = analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit,
        expected_success_max=num_requests_to_hit_limit,
        expected_original_id="S1",
        expected_effective_id_own="S1",
        expected_effective_id_overflow="S2"
    )

    s1_as_s1_count = 0
    s1_as_s2_count = 0
    for r in successful_responses:
        data = r.json()
        if data["effective_scenario_id"] == "S1":
            s1_as_s1_count += 1
        elif data["effective_scenario_id"] == "S2":
            s1_as_s2_count += 1

    assert s1_as_s1_count <= 20
    assert s1_as_s2_count <= 20
    assert s1_as_s1_count + s1_as_s2_count == num_requests_to_hit_limit


@pytest.mark.asyncio
async def test_scenario_s2_limits(async_client: httpx.AsyncClient):
    """Tests S2: min 20, extra 20. Effective max = 20."""
    num_requests_to_hit_limit = 20
    num_requests_over_limit = num_requests_to_hit_limit + 5

    responses = await make_concurrent_requests_async(async_client, "S2", num_requests_over_limit)
    analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit,
        expected_success_max=num_requests_to_hit_limit,
        expected_original_id="S2",
        expected_effective_id_own="S2"
    )


@pytest.mark.asyncio
async def test_scenario_s3_limits(async_client: httpx.AsyncClient):
    """Tests S3: min 5, extra 60, overflows to S2. Effective max = 25."""
    num_requests_to_hit_limit = 25
    num_requests_over_limit = num_requests_to_hit_limit + 5

    responses = await make_concurrent_requests_async(async_client, "S3", num_requests_over_limit)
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

    assert s3_as_s3_count <= 5
    assert s3_as_s2_count <= 20
    assert s3_as_s3_count + s3_as_s2_count == num_requests_to_hit_limit


@pytest.mark.asyncio
async def test_scenario_s4_limits(async_client: httpx.AsyncClient):
    """Tests S4: min 0, extra 10. Effective max = 0. Should always fail."""
    responses = await make_concurrent_requests_async(async_client, "S4", 5)
    analyze_responses(
        responses,
        expected_success_min=0,
        expected_success_max=0,
        expected_original_id="S4",
        expected_effective_id_own="S4"
    )
    for r in responses:
        assert r.status_code == 429


@pytest.mark.asyncio
async def test_scenario_s5_limits(async_client: httpx.AsyncClient):
    """Tests S5: min 10, extra 10. Effective max = 10."""
    num_requests_to_hit_limit = 10
    num_requests_over_limit = num_requests_to_hit_limit + 5

    responses = await make_concurrent_requests_async(async_client, "S5", num_requests_over_limit)
    analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit,
        expected_success_max=num_requests_to_hit_limit,
        expected_original_id="S5",
        expected_effective_id_own="S5"
    )


@pytest.mark.asyncio
async def test_invalid_scenario_id(async_client: httpx.AsyncClient):
    """Tests request with an invalid scenario ID."""
    response = await async_client.post("/gateway/infer",
                                       json={"scenario_id": "S_INVALID", "user_prompt": "test_invalid"})
    assert response.status_code == 400
    assert "invalid or missing" in response.json()["detail"].lower()


@pytest.mark.asyncio
async def test_s1_and_s3_competing_for_s2_capacity(async_client: httpx.AsyncClient):
    """
    Tests interaction: S1 and S3 try to overflow to S2.
    """
    # Step 1: Fill S2's capacity
    s2_fill_responses = await make_concurrent_requests_async(async_client, "S2", 20, prompt_prefix="s2_fill")
    s2_successful = [r for r in s2_fill_responses if r.status_code == 200]
    assert len(s2_successful) == 20, f"Failed to fill S2 capacity, got {len(s2_successful)}"

    # Step 2: Try S1
    print("Testing S1 after S2 is full...")
    s1_responses_after_s2_full = await make_concurrent_requests_async(async_client, "S1", 25,
                                                                      prompt_prefix="s1_after_s2")
    s1_successful_count = sum(1 for r in s1_responses_after_s2_full if r.status_code == 200)
    assert s1_successful_count <= 20, f"S1 should only get its own min (20) when S2 is full for borrowing, got {s1_successful_count}"
    for r in s1_responses_after_s2_full:
        if r.status_code == 200:
            data = r.json()
            assert data["original_scenario_id"] == "S1"
            assert data["effective_scenario_id"] == "S1", "S1 should not effectively use S2 if S2 is full for borrowing"

    # Step 3: Try S3
    print("Testing S3 after S2 is full (and after S1's attempts)...")
    s3_responses_after_s2_full = await make_concurrent_requests_async(async_client, "S3", 10,
                                                                      prompt_prefix="s3_after_s2")
    s3_successful_count = sum(1 for r in s3_responses_after_s2_full if r.status_code == 200)
    assert s3_successful_count <= 5, f"S3 should only get its own min (5) when S2 is full for borrowing, got {s3_successful_count}"
    for r in s3_responses_after_s2_full:
        if r.status_code == 200:
            data = r.json()
            assert data["original_scenario_id"] == "S3"
            assert data["effective_scenario_id"] == "S3", "S3 should not effectively use S2 if S2 is full for borrowing"