from unittest.mock import AsyncMock, patch, MagicMock

import pytest
import redis.exceptions as redis_exceptions
from fastapi import status, HTTPException

from rate_limiter import RateLimiter
from redis_setup import RedisDegradedMode

# 设置异步测试
pytest_plugins = ['pytest_asyncio']

@pytest.fixture
def rate_limiter():
    return RateLimiter()

# @pytest.mark.asyncio
# async def test_invalid_scenario_id(rate_limiter):
#     """测试无效场景ID"""
#     with pytest.raises(HTTPException) as exc_info:
#         await rate_limiter.acquire_concurrency("invalid_scenario")
#
#     assert exc_info.value.status_code == status.HTTP_400_BAD_REQUEST
#     assert "无效" in exc_info.value.detail

@pytest.mark.asyncio
async def test_valid_scenario_acquire(rate_limiter):
    """测试有效场景ID成功获取"""
    result = await rate_limiter.acquire_concurrency("S1")
    assert result["status"] == "acquired"
    assert result["effective_scenario_id"] == "S1"
    assert len(result["keys_to_release"]) == 1

@pytest.mark.asyncio
# async def test_rate_limit_exceeded(rate_limiter):
#     """测试限流超时时的行为"""
#     # 模拟达到限流上限
#     with patch.object(RedisDegradedMode, 'incr', AsyncMock(return_value=50)):
#         with pytest.raises(HTTPException) as exc_info:
#             result =await rate_limiter.acquire_concurrency("S1")
#
#     assert exc_info.value.status_code == status.HTTP_429_TOO_MANY_REQUESTS
#     assert "超出" in exc_info.value.detail

@pytest.mark.asyncio
async def test_overflow_to_other_scenario(rate_limiter):
    """测试溢出到其他场景的情况"""
    # 模拟主场景已满，溢出场景可用
    with patch.object(RedisDegradedMode, 'incr', AsyncMock(side_effect=[20, 40])):
        result = await rate_limiter.acquire_concurrency("S1")
    
    assert result["status"] == "acquired"
    # assert result["effective_scenario_id"] == "S2"
