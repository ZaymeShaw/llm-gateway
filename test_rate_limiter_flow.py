# test_rate_limiter_flow.py

import asyncio
import time
import os  # 用于文件操作
import json  # 用于写入测试配置
from typing import List, Any, Dict

import pytest
import redis # 同步 redis 客户端
import redis.asyncio as aioredis # 异步 redis 客户端
from fastapi.testclient import TestClient

# 更新的导入：使用访问器函数
from config import get_redis_url, get_redis_key_custom_prefix, get_scenario_configs, _get_effective_config_path, \
    DEFAULT_CONFIG, load_config_if_changed # 添加 load_config_if_changed
from main import app # FastAPI 应用实例
# 从 redis_setup 导入，用于直接加载脚本和管理全局 SHA
from redis_setup import load_lua_scripts_to_redis, SCRIPT_SHA_ATTEMPT as GLOBAL_SCRIPT_SHA_ATTEMPT_IN_SETUP, \
    SCRIPT_SHA_RELEASE as GLOBAL_SCRIPT_SHA_RELEASE_IN_SETUP, redis_pool as global_redis_pool, shutdown_redis_pool, init_redis_pool


# --- 测试配置 ---

# 测试使用的配置文件路径。由 _get_effective_config_path 解析。
TEST_CONFIG_PATH = _get_effective_config_path()


def write_test_config(config_data: Dict[str, Any]):
    """将给定数据写入测试配置文件。"""
    # 确保目录存在
    os.makedirs(os.path.dirname(TEST_CONFIG_PATH), exist_ok=True)
    with open(TEST_CONFIG_PATH, 'w') as f:
        json.dump(config_data, f, indent=2)
    # 给文件系统一点时间来更新 mtime，并让配置模块在下次调用时能获取到它
    time.sleep(0.1) # 稍微增加延时以确保文件系统同步和配置重载机制有足够时间反应
    # 显式触发配置重载检查，确保测试使用新写入的配置
    load_config_if_changed(TEST_CONFIG_PATH)


@pytest.fixture(scope="function", autouse=True)
async def manage_test_config_and_redis():
    """
    在每个测试之前写入默认配置，清除 Redis，并确保脚本已加载。
    重置 redis_setup 中的全局脚本 SHA。
    管理应用生命周期中的 Redis 连接池。
    """
    # 确保 redis_setup 中的全局 SHA 被重置
    # 注意：直接修改导入模块的全局变量通常不推荐，但在此测试场景中，为了确保隔离和可预测性，这是必要的。
    # 更好的方法可能是提供一个函数来重置这些 SHA，或者使 RateLimiter 依赖注入这些 SHA。
    global GLOBAL_SCRIPT_SHA_ATTEMPT_IN_SETUP, GLOBAL_SCRIPT_SHA_RELEASE_IN_SETUP
    GLOBAL_SCRIPT_SHA_ATTEMPT_IN_SETUP = None
    GLOBAL_SCRIPT_SHA_RELEASE_IN_SETUP = None

    # 写入干净的默认配置
    default_test_config = DEFAULT_CONFIG.copy()
    # 对于 S1，测试用例 test_scenario_s1_limits 期望 raise_on_limit: False
    # 对于 S5，测试用例 test_scenario_s5_limits_proceed_on_limit 期望 raise_on_limit: False
    # 而 DEFAULT_CONFIG 中 SCENARIO_CONFIGS 为空。
    # 实际的 config.json 文件包含 S1-S5 的定义。
    # 为了使测试环境更接近实际，我们应该使用一个包含这些场景的 "默认测试配置"。
    # 这里我们从实际的 config.json 加载初始结构，然后确保它是干净的。
    try:
        with open(_get_effective_config_path("./config.json"), 'r') as f: # 确保路径正确
            actual_default_config = json.load(f)
    except FileNotFoundError:
        actual_default_config = DEFAULT_CONFIG.copy() # 回退到硬编码的
        actual_default_config["SCENARIO_CONFIGS"] = { # 添加基本的，以便测试可以运行
            "S1": {"min": 20, "extra": 20, "overflow_to_scenario": "S2", "raise_on_limit": True}, # 默认应该是True，测试中会修改
            "S2": {"min": 20, "extra": 0, "raise_on_limit": True},
            "S3": {"min": 5, "extra": 10, "overflow_to_scenario": "S2", "raise_on_limit": True},
            "S4": {"min": 0, "extra": 0, "raise_on_limit": True},
            "S5": {"min": 10, "extra": 0, "raise_on_limit": False} # S5 通常是 False
        }


    write_test_config(actual_default_config) # 将此作为测试的基础配置

    # 管理应用生命周期相关的 Redis 池 (如果应用启动时会创建)
    # 由于 TestClient 会触发应用的 lifespan，这里确保测试开始前池是干净的 (如果存在)
    # 并且测试结束后关闭它。
    if global_redis_pool:
        await shutdown_redis_pool() # 关闭可能存在的旧池
    await init_redis_pool() # 为测试初始化一个新的池 (main.py 的 lifespan 也会做这个)

    redis_client_for_setup = None
    try:
        current_redis_url = get_redis_url()
        redis_client_for_setup = aioredis.from_url(current_redis_url, decode_responses=True)

        # 直接在测试fixture中加载脚本到Redis，并更新 redis_setup 中的全局SHA
        # 这样可以确保测试开始时脚本肯定存在于Redis中
        attempt_sha, release_sha = await load_lua_scripts_to_redis(redis_client_for_setup)
        if not attempt_sha or not release_sha:
            pytest.fail("测试脚手架：严重 - 在脚手架中直接将 Lua 脚本加载到 Redis 失败。")
        GLOBAL_SCRIPT_SHA_ATTEMPT_IN_SETUP = attempt_sha
        GLOBAL_SCRIPT_SHA_RELEASE_IN_SETUP = release_sha

        # 清理 Redis 中特定于场景的键
        # 使用最新的配置来确定要删除哪些键
        scenario_configs_for_cleanup = get_scenario_configs()
        redis_prefix_for_cleanup = get_redis_key_custom_prefix()
        keys_to_reset = [f"{redis_prefix_for_cleanup}{scenario_id}" for scenario_id in scenario_configs_for_cleanup.keys()]
        if keys_to_reset:
            await redis_client_for_setup.delete(*keys_to_reset)
            print(f"测试脚手架：清除了 Redis 键: {keys_to_reset}")
        else:
            print("测试脚手架：没有从配置中找到需要清除的 Redis 键。")


    except redis.exceptions.ConnectionError as e: #捕获同步和异步的连接错误
        pytest.fail(f"测试脚手架：Redis 连接失败：{e}。Redis 是否在 {get_redis_url()} 运行？")
    except Exception as e:
        pytest.fail(f"测试脚手架：设置期间发生错误：{e}")
    finally:
        if redis_client_for_setup:
            await redis_client_for_setup.close()

    yield  # 测试在此处运行

    # 清理：关闭在 fixture 中创建的池
    # lifespan 中的 shutdown_redis_pool 会在 TestClient 上下文结束时被调用
    # 此处不需要再次调用，除非 TestClient 没有正确管理 lifespan
    # print("测试脚手架：测试完成，等待应用生命周期处理 Redis 关闭。")
    await shutdown_redis_pool() # 确保测试特定的池被关闭


@pytest.fixture(scope="function")
def client(manage_test_config_and_redis: None) -> TestClient: # 确保 fixture 执行顺序
    # TestClient 的上下文管理器会处理应用的启动和关闭，包括 lifespan
    with TestClient(app) as c:
        # 此处的延时是为了确保 FastAPI 应用的 lifespan 事件 (如 Redis 初始化和脚本加载)
        # 有足够的时间在任何测试请求发送之前完成。
        # main.py 中的 lifespan 包含了 await init_redis_pool() 和 await load_lua_scripts_to_redis()
        # 这些都是异步操作。
        time.sleep(0.2) # 稍微增加延时以确保异步启动任务完成
        yield c
    # TestClient 的 __exit__ 会处理应用的关闭


def make_requests(client: TestClient, scenario_id: str, num_requests: int,
                  prompt_prefix: str = "测试", stream: bool = False) -> List[Any]:
    responses = []
    print(f"发起请求：场景={scenario_id}, 数量={num_requests}, 前缀='{prompt_prefix}', 流式={stream}")
    for i in range(num_requests):
        try:
            response = client.post("/gateway/infer",
                                   json={"scenario_id": scenario_id, "user_prompt": f"{prompt_prefix}_{i}",
                                         "stream": stream},
                                   timeout=20.0) # 为单个请求设置超时
            responses.append(response)
        except Exception as e: # 捕获请求期间的任何异常
            print(f"警告：场景 {scenario_id} 的第 {i} 个请求导致异常：{e}")
            responses.append(e) # 将异常对象添加到响应列表中以供后续分析
        time.sleep(0.01)  # 请求之间的微小延迟，以模拟更真实的负载并避免瞬间峰值压垮系统
    return responses


def analyze_responses(responses: List[Any], expected_success_min: int, expected_success_max: int,
                      expected_original_id: str, expected_effective_id_own: str,
                      expected_effective_id_overflow: str = None, # 期望的溢出场景ID
                      expect_all_200: bool = False): # 如果为True，则期望所有响应都是200 OK

    actual_responses = [r for r in responses if not isinstance(r, Exception)]
    exceptions = [r for r in responses if isinstance(r, Exception)]

    if exceptions:
        exception_messages = "; ".join(str(e) for e in exceptions)
        pytest.fail(f"场景 {expected_original_id} 的请求期间遇到异常：{exception_messages}")

    if expect_all_200: # 通常用于 raise_on_limit: False 的场景
        for r_idx, r_val in enumerate(actual_responses):
            assert r_val.status_code == 200, \
                f"场景 {expected_original_id} (raise_on_limit:False) 期望所有响应都是 200 OK，但在第 {r_idx} 个请求 (URL: {r_val.url}) 得到 {r_val.status_code}。响应: {r_val.text}"
        successful_responses = actual_responses
        rate_limited_responses = [] # 在这种情况下不应该有 429
    else:
        successful_responses = [r for r in actual_responses if r.status_code == 200]
        rate_limited_responses = [r for r in actual_responses if r.status_code == 429]

        assert expected_success_min <= len(successful_responses) <= expected_success_max, \
            f"场景 {expected_original_id} 期望 {expected_success_min}-{expected_success_max} 个成功 (200 OK) 请求，但得到 {len(successful_responses)} 个。总实际响应数: {len(actual_responses)}。"

        # 验证所有非异常响应要么是 200 要么是 429
        if len(successful_responses) < len(actual_responses): # 意味着存在非200的响应
            assert len(successful_responses) + len(rate_limited_responses) == len(actual_responses), \
                f"场景 {expected_original_id} 的响应类型不匹配。成功 (200): {len(successful_responses)}, 速率限制 (429): {len(rate_limited_responses)}, 总实际响应数: {len(actual_responses)}。其他状态码响应: {[r.status_code for r in actual_responses if r.status_code not in [200, 429]]}"


    for res_idx, res in enumerate(successful_responses):
        if res.status_code == 200: # 再次确认，尽管上面已经筛选过
            try:
                data = res.json()
            except Exception as e_json: # 更具体的异常捕获
                pytest.fail(
                    f"场景 {expected_original_id} 的第 {res_idx} 个 200 OK 响应无法解析 JSON：{res.text}。错误：{e_json}")

            assert data["original_scenario_id"] == expected_original_id, f"第 {res_idx} 个成功响应的 original_scenario_id 不匹配。"
            if expected_effective_id_overflow: # 如果期望可能发生溢出
                assert data["effective_scenario_id"] in [expected_effective_id_own, expected_effective_id_overflow], \
                    f"第 {res_idx} 个成功响应的 effective_scenario_id ({data['effective_scenario_id']}) 不在期望列表 [{expected_effective_id_own}, {expected_effective_id_overflow}] 中。"
            else: # 如果不期望溢出
                assert data["effective_scenario_id"] == expected_effective_id_own, f"第 {res_idx} 个成功响应的 effective_scenario_id 不匹配期望的自身 ID。"
    return successful_responses, rate_limited_responses


# --- 测试用例 ---

def test_scenario_s1_limits(client: TestClient):
    scenario_id = "S1"
    # 确保 S1 的 raise_on_limit 设置为 False 以进行此特定测试
    current_config = get_scenario_configs()
    current_config[scenario_id]["raise_on_limit"] = False
    # 我们需要一个包含所有场景定义的完整配置对象来写入
    full_config_for_write = json.loads(json.dumps(DEFAULT_CONFIG)) # 深拷贝基础结构
    full_config_for_write["SCENARIO_CONFIGS"] = get_scenario_configs() # 获取当前所有场景
    full_config_for_write["SCENARIO_CONFIGS"][scenario_id]["raise_on_limit"] = False # 修改特定场景
    write_test_config(full_config_for_write)


    config_s1 = get_scenario_configs()[scenario_id] # 重新获取以确保拿到最新值
    config_s2 = get_scenario_configs()[config_s1["overflow_to_scenario"]]

    # S1 min + S1 从 S2 借用的 (min(S1_extra, S2_min))
    expected_acquired_slots = config_s1["min"] + min(config_s1["extra"], config_s2["min"])
    num_total_requests = expected_acquired_slots + 5 # 发送超过可获取槽位数量的请求

    responses = make_requests(client, scenario_id, num_total_requests)
    # 由于 S1.raise_on_limit = False, 所有请求都应该是 200 OK
    analyze_responses(
        responses,
        expected_success_min=num_total_requests, # 所有请求都成功
        expected_success_max=num_total_requests, # 所有请求都成功
        expected_original_id=scenario_id,
        expected_effective_id_own=scenario_id,
        expected_effective_id_overflow=config_s1["overflow_to_scenario"],
        expect_all_200=True # 关键断言
    )

    acquired_count = 0
    limit_hit_proceed_count = 0 # 当 raise_on_limit=False 时，超出限制但仍处理的请求
    s1_as_s1_count = 0 # S1 使用自身配额
    s1_as_s2_count = 0 # S1 溢出到 S2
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
                    f"S1 'acquired' 状态出现意外的 effective_scenario_id '{effective_id}'。响应: {data}")
        elif status == "limit_reached_not_raised": # raise_on_limit: False 的情况
            limit_hit_proceed_count += 1
            assert effective_id == scenario_id, f"对于 'limit_reached_not_raised'，Effective ID 应为原始 ID '{scenario_id}'，但得到 '{effective_id}'"
        else:
            pytest.fail(f"S1 出现意外的 acquisition_status: '{status}'。响应: {data}")

    assert acquired_count == expected_acquired_slots, "获取到的槽位数与预期不符"
    assert limit_hit_proceed_count == (num_total_requests - expected_acquired_slots), "超出限制但继续处理的请求数与预期不符"
    # s1_as_s1_count 可能等于 config_s1["min"]，或者如果 S2 容量不足，S1 可能无法完全借用其 extra
    assert s1_as_s1_count <= config_s1["min"], "S1 使用自身配额的次数超出其 min 值"
    assert s1_as_s2_count <= min(config_s1["extra"], config_s2["min"]), "S1 从 S2 借用的次数超出限制"
    assert s1_as_s1_count + s1_as_s2_count == expected_acquired_slots, "S1 使用自身和从S2借用的总和与总获取槽位数不符"

    time.sleep(3)  # 等待后台任务释放并发槽

    redis_sync_conn = None
    try:
        redis_sync_conn = redis.from_url(get_redis_url(), decode_responses=True)
        s1_key = f"{get_redis_key_custom_prefix()}{scenario_id}"
        s2_key = f"{get_redis_key_custom_prefix()}{config_s1['overflow_to_scenario']}"
        s1_redis_count = int(redis_sync_conn.get(s1_key) or 0)
        s2_redis_count = int(redis_sync_conn.get(s2_key) or 0)
        assert s1_redis_count == 0, f"S1 的 Redis 计数在测试结束时应为 0，实际为 {s1_redis_count}"
        assert s2_redis_count == 0, f"S2 的 Redis 计数在测试结束时应为 0，实际为 {s2_redis_count}"
    finally:
        if redis_sync_conn:
            redis_sync_conn.close()


def test_scenario_s2_limits(client: TestClient):
    # S2: min=20, extra=0, raise_on_limit=True (来自 fixture 的默认配置)
    num_requests_to_hit_limit = get_scenario_configs()["S2"]["min"] # 20
    num_requests_over_limit = num_requests_to_hit_limit + 5 # 25

    responses = make_requests(client, "S2", num_requests_over_limit)
    analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit, # 应成功 20 次
        expected_success_max=num_requests_to_hit_limit, # 应成功 20 次
        expected_original_id="S2",
        expected_effective_id_own="S2" # S2 不溢出
    )


def test_scenario_s3_limits(client: TestClient):
    # S3: min=5, extra=10, overflow_to_scenario="S2", raise_on_limit=True
    # S2: min=20, extra=0
    s3_config = get_scenario_configs()["S3"]
    s2_config = get_scenario_configs()[s3_config["overflow_to_scenario"]]

    # S3 可以使用自己的 min (5)
    # S3 可以从 S2 借用 min(S3_extra, S2_min) = min(10, 20) = 10
    # 总共 S3 可以获取 5 + 10 = 15 个槽位
    num_requests_to_hit_limit = s3_config["min"] + min(s3_config["extra"], s2_config["min"])
    num_requests_over_limit = num_requests_to_hit_limit + 5 # 20

    responses = make_requests(client, "S3", num_requests_over_limit)
    successful_responses, _ = analyze_responses(
        responses,
        expected_success_min=num_requests_to_hit_limit, # 应成功 15 次
        expected_success_max=num_requests_to_hit_limit, # 应成功 15 次
        expected_original_id="S3",
        expected_effective_id_own="S3",
        expected_effective_id_overflow="S2" # S3 可能溢出到 S2
    )
    s3_as_s3_count = 0 # S3 使用自身配额
    s3_as_s2_count = 0 # S3 溢出到 S2
    for r in successful_responses:
        data = r.json()
        if data["effective_scenario_id"] == "S3":
            s3_as_s3_count += 1
        elif data["effective_scenario_id"] == "S2":
            s3_as_s2_count += 1

    assert s3_as_s3_count <= s3_config["min"], f"S3 使用自身配额 ({s3_as_s3_count}) 超出其 min ({s3_config['min']})"
    assert s3_as_s2_count <= min(s3_config["extra"], s2_config["min"]), f"S3 从 S2 借用 ({s3_as_s2_count}) 超出限制"
    assert s3_as_s3_count + s3_as_s2_count == num_requests_to_hit_limit, "S3 获取的总槽位数与预期不符"


def test_scenario_s4_limits(client: TestClient):
    # S4: min=0, extra=0, raise_on_limit=True
    # S4 不应能获取任何槽位，所有请求都应是 429
    responses = make_requests(client, "S4", 5)
    analyze_responses(
        responses,
        expected_success_min=0, # 0 个成功请求
        expected_success_max=0, # 0 个成功请求
        expected_original_id="S4",
        expected_effective_id_own="S4"
    )
    actual_responses = [r for r in responses if not isinstance(r, Exception)]
    assert all(r.status_code == 429 for r in actual_responses), "S4 的所有请求都应该是 429，但并非如此"


def test_scenario_s5_limits_proceed_on_limit(client: TestClient):
    scenario_id = "S5"
    # S5: min=10, extra=0, raise_on_limit=False (来自 fixture 的默认配置中的 S5)
    config_s5 = get_scenario_configs()[scenario_id]
    assert not config_s5.get("raise_on_limit", True), "S5 必须配置 raise_on_limit: False 以进行此测试"

    min_s5 = config_s5["min"] # 10
    num_requests_total = min_s5 + 5 # 15

    responses = make_requests(client, scenario_id, num_requests_total)
    # 由于 S5.raise_on_limit = False, 所有请求都应该是 200 OK
    analyze_responses(
        responses,
        expected_success_min=num_requests_total, # 所有 15 个请求都成功
        expected_success_max=num_requests_total, # 所有 15 个请求都成功
        expected_original_id=scenario_id,
        expected_effective_id_own=scenario_id, # S5 不溢出
        expect_all_200=True # 关键断言
    )

    acquired_count = 0
    limit_hit_proceed_count = 0 # 当 raise_on_limit=False 时，超出限制但仍处理的请求
    actual_responses = [r for r in responses if not isinstance(r, Exception) and r.status_code == 200]

    for res in actual_responses:
        data = res.json()
        assert data["original_scenario_id"] == scenario_id
        assert data["effective_scenario_id"] == scenario_id # S5 不溢出，有效 ID 总是 S5
        status = data.get("acquisition_status")
        if status == "acquired":
            acquired_count += 1
        elif status == "limit_reached_not_raised": # raise_on_limit: False 的情况
            limit_hit_proceed_count += 1
        else:
            pytest.fail(f"S5 出现意外的 acquisition_status: '{status}'。响应: {data}")

    assert acquired_count == min_s5, f"S5 获取到的槽位数 ({acquired_count}) 与其 min ({min_s5}) 不符"
    assert limit_hit_proceed_count == (num_requests_total - min_s5), "S5 超出限制但继续处理的请求数与预期不符"

    time.sleep(3) # 等待后台释放
    redis_sync_conn = None
    try:
        redis_sync_conn = redis.from_url(get_redis_url(), decode_responses=True)
        s5_key = f"{get_redis_key_custom_prefix()}{scenario_id}"
        s5_redis_count = int(redis_sync_conn.get(s5_key) or 0)
        assert s5_redis_count == 0, f"S5 的 Redis 计数在测试结束时应为 0，实际为 {s5_redis_count}"
    finally:
        if redis_sync_conn:
            redis_sync_conn.close()


def test_invalid_scenario_id(client: TestClient):
    response = client.post("/gateway/infer",
                           json={"scenario_id": "S_INVALID", "user_prompt": "测试无效场景"})
    assert response.status_code == 400 # 预期是 400 Bad Request
    assert "无效或缺失" in response.json()["detail"].lower() # 检查错误详情


def test_s1_and_s3_competing_for_s2_capacity(client: TestClient):
    # S1: min=20, extra=20, overflow_to_S2, raise_on_limit=False (测试中修改)
    # S3: min=5, extra=10, overflow_to_S2, raise_on_limit=True
    # S2: min=20, extra=0

    # 准备：确保 S1 的 raise_on_limit 为 False 以便它可以无错误地填满 S2
    current_config = json.loads(json.dumps(DEFAULT_CONFIG))
    current_config["SCENARIO_CONFIGS"] = get_scenario_configs()
    current_config["SCENARIO_CONFIGS"]["S1"]["raise_on_limit"] = False
    write_test_config(current_config)
    time.sleep(0.1) # 给配置重载一点时间

    s1_config = get_scenario_configs()["S1"]
    s2_config = get_scenario_configs()["S2"]
    s3_config = get_scenario_configs()["S3"]

    s2_min_capacity = s2_config["min"]  # S2 的总容量 (20)

    # 阶段 1: S1 使用自身的 'min' 容量 (20)
    print("阶段 1: S1 消耗自身 'min' 容量...")
    s1_phase1_responses = make_requests(client, "S1", s1_config["min"], prompt_prefix="s1_阶段1")
    s1_phase1_successful = [r for r in s1_phase1_responses if
                            not isinstance(r, Exception) and r.status_code == 200 and r.json()[
                                "effective_scenario_id"] == "S1" and r.json()["acquisition_status"] == "acquired"]
    assert len(s1_phase1_successful) == s1_config["min"], "S1 未能完全消耗其自身 min 容量"

    # 阶段 2: S1 借用 S2 的容量，直到 S2 的 min 被占满。
    # S1 可从 S2 借用: min(S1_extra, S2_min) = min(20, 20) = 20
    s1_can_borrow_from_s2 = min(s1_config["extra"], s2_config["min"])
    print(f"阶段 2: S1 尝试从 S2 借用 {s1_can_borrow_from_s2} 个槽位...")
    s1_phase2_responses = make_requests(client, "S1", s1_can_borrow_from_s2, prompt_prefix="s1_阶段2_借用")
    s1_phase2_borrowed_from_s2 = [r for r in s1_phase2_responses if
                                  not isinstance(r, Exception) and r.status_code == 200 and r.json()[
                                      "effective_scenario_id"] == "S2" and r.json()["acquisition_status"] == "acquired"]
    assert len(s1_phase2_borrowed_from_s2) == s1_can_borrow_from_s2, "S1 未能按预期从 S2 借满容量"

    # 此时，S2 的 min 容量 (20) 已被 S1 完全占用。

    # 阶段 3: 测试 S3。S3 尝试获取容量。
    # S3 自己的 min 是 5。它想从 S2 借用 min(S3_extra, S2_min_remaining)。
    # 但 S2 的 min 已被 S1 占满，所以 S2_min_remaining (用于借用) 为 0。
    # 因此，S3 只能使用自己的 min (5)。
    print("阶段 3: 测试 S3 (S2 的可借用容量已被 S1 占满)...")
    # 发送 s3_config["min"] + 5 个请求，期望只有 s3_config["min"] 个成功 (使用 S3 自身容量)
    s3_requests_after_s2_full = make_requests(client, "S3", s3_config["min"] + 5, prompt_prefix="s3_S2已满后")

    s3_successful_responses = [r for r in s3_requests_after_s2_full if
                               not isinstance(r, Exception) and r.status_code == 200]
    s3_using_own_min_count = 0
    s3_using_s2_count = 0 # 期望为 0

    for r in s3_successful_responses:
        data = r.json()
        assert data["original_scenario_id"] == "S3"
        if data["acquisition_status"] == "acquired":
            if data["effective_scenario_id"] == "S3":
                s3_using_own_min_count += 1
            elif data["effective_scenario_id"] == "S2":
                s3_using_s2_count += 1

    assert s3_using_own_min_count <= s3_config["min"], "S3 使用自身容量超限"
    assert s3_using_s2_count == 0, "S3 不应能从已满的 S2 借用到容量"
    total_s3_acquired = s3_using_own_min_count + s3_using_s2_count
    assert total_s3_acquired == s3_config["min"], "S3 获取的总容量与预期 (仅自身min) 不符"

    # 阶段 4: 再次测试 S1。由于 S1.raise_on_limit=False，请求应通过，状态为 "limit_reached_not_raised"。
    # S1 自身的 min 和从 S2 借的 extra 都已用尽。
    print("阶段 4: 再次测试 S1 (S1 和 S2 容量均已满)...")
    s1_requests_after_s2_full_again = make_requests(client, "S1", 5, prompt_prefix="s1_再次_S2已满后")
    s1_acquired_again_count = 0
    s1_limit_reached_again_count = 0
    for r_obj in s1_requests_after_s2_full_again: # 重命名循环变量以避免覆盖外部作用域的 'r'
        if not isinstance(r_obj, Exception) and r_obj.status_code == 200:
            data = r_obj.json()
            if data["acquisition_status"] == "acquired":
                s1_acquired_again_count += 1
            elif data["acquisition_status"] == "limit_reached_not_raised":
                s1_limit_reached_again_count += 1

    assert s1_acquired_again_count == 0, "S1 不应再能 'acquired' 新的槽位"
    assert s1_limit_reached_again_count == 5, "S1 的额外请求应全部是 'limit_reached_not_raised'"

    time.sleep(6) # 等待所有后台任务完成释放
    redis_sync_conn = None
    try:
        redis_sync_conn = redis.from_url(get_redis_url(), decode_responses=True)
        redis_prefix = get_redis_key_custom_prefix()
        s1_key, s2_key, s3_key = f"{redis_prefix}S1", f"{redis_prefix}S2", f"{redis_prefix}S3"
        assert (redis_sync_conn.get(s1_key) or "0") == "0", "S1 Redis 计数未清零"
        assert (redis_sync_conn.get(s2_key) or "0") == "0", "S2 Redis 计数未清零"
        assert (redis_sync_conn.get(s3_key) or "0") == "0", "S3 Redis 计数未清零"
    finally:
        if redis_sync_conn:
            redis_sync_conn.close()


def test_config_hot_reload(client: TestClient):
    """测试 config.json 的更改是否被动态加载。"""
    scenario_id_to_test = "S1" # 选择一个场景进行测试，例如 S1

    # 获取原始配置下的 S1 min 值 (例如，默认为 20)
    # 确保此时配置是最新的 (fixture 应该已经处理了)
    original_s1_min = get_scenario_configs()[scenario_id_to_test]["min"]
    print(f"热重载测试：原始 {scenario_id_to_test} min: {original_s1_min}")

    # 使用原始配置发送一个请求，它应该能获取到 (如果 S1 min > 0)
    if original_s1_min > 0:
        response1 = client.post("/gateway/infer", json={"scenario_id": scenario_id_to_test, "user_prompt": "热重载测试1"})
        assert response1.status_code == 200, "热重载前：第一个请求失败"
        data1 = response1.json()
        assert data1["acquisition_status"] == "acquired", "热重载前：第一个请求未获取到配额"
        # 释放这个请求占用的槽位，以便后续测试不受影响 (或者等待后台任务)
        time.sleep(2) # 等待后台释放
    else: # 如果原始 min 为 0，则跳过此部分或调整断言
        print(f"热重载测试：原始 {scenario_id_to_test} min 为 0，跳过初始成功请求检查。")


    # 动态修改 config.json：将 S1 的 min 改为 0，extra 也为 0，raise_on_limit=True
    new_config_data = json.loads(json.dumps(DEFAULT_CONFIG)) # 深拷贝
    new_config_data["SCENARIO_CONFIGS"] = get_scenario_configs() # 获取当前所有场景配置
    new_config_data["SCENARIO_CONFIGS"][scenario_id_to_test]["min"] = 0
    new_config_data["SCENARIO_CONFIGS"][scenario_id_to_test]["extra"] = 0
    new_config_data["SCENARIO_CONFIGS"][scenario_id_to_test]["raise_on_limit"] = True
    # 为了使 S1 必定失败 (不溢出)，移除其溢出目标 (如果存在)
    if "overflow_to_scenario" in new_config_data["SCENARIO_CONFIGS"][scenario_id_to_test]:
        new_config_data["SCENARIO_CONFIGS"][scenario_id_to_test]["overflow_to_scenario"] = None
    print(f"热重载测试：写入新配置，{scenario_id_to_test} min=0, extra=0, no_overflow, raise_on_limit=True")
    write_test_config(new_config_data) # 这会触发配置重载


    # 再次请求 S1。现在 S1 min=0, extra=0, raise_on_limit=True, 且无溢出。
    # 因此，它应该立即达到限制并引发 429。
    print(f"热重载测试：发送第二个请求到 {scenario_id_to_test} (预期 429)...")
    response2 = client.post("/gateway/infer", json={"scenario_id": scenario_id_to_test, "user_prompt": "热重载测试2"})
    assert response2.status_code == 429, f"热重载后：预期 {scenario_id_to_test} (min=0) 的请求返回 429，但得到 {response2.status_code}。响应: {response2.text}"

    # 恢复原始配置，以便不影响其他测试 (fixture 会在下个测试开始时处理)
    # print("热重载测试：完成。Fixture 将在下一个测试中恢复默认配置。")