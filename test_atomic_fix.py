#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
测试原子性修复的脚本
专门验证在高并发情况下min不会超过配置限制
"""

import asyncio
import json
import time
from typing import List, Dict
import aiohttp
import logging

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class AtomicFixTester:
    def __init__(self, base_url: str = "http://localhost:8000"):
        self.base_url = base_url
        self.session = None
        
    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self
        
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
    
    async def send_request(self, scenario_id: str, request_id: int) -> Dict:
        """发送单个请求"""
        url = f"{self.base_url}/gateway/infer"
        payload = {
            "scenario_id": scenario_id,
            "user_prompt": f"原子性测试请求 {request_id}",
            "stream": False
        }
        
        start_time = time.time()
        try:
            async with self.session.post(url, json=payload) as response:
                result = await response.json()
                end_time = time.time()
                
                return {
                    "request_id": request_id,
                    "status_code": response.status,
                    "response_time": end_time - start_time,
                    "result": result,
                    "success": response.status == 200
                }
        except Exception as e:
            end_time = time.time()
            return {
                "request_id": request_id,
                "status_code": 0,
                "response_time": end_time - start_time,
                "error": str(e),
                "success": False
            }
    
    async def get_metrics(self) -> Dict:
        """获取当前指标"""
        try:
            async with self.session.get(f"{self.base_url}/metrics") as response:
                if response.status == 200:
                    return await response.json()
                else:
                    logger.error(f"获取指标失败: {response.status}")
                    return {}
        except Exception as e:
            logger.error(f"获取指标异常: {e}")
            return {}
    
    async def test_high_concurrency_atomic(self, scenario_id: str, concurrent_count: int, rounds: int = 5):
        """测试高并发下的原子性"""
        logger.info(f"开始原子性测试：场景 {scenario_id}，并发数 {concurrent_count}，轮次 {rounds}")
        
        # 获取场景配置
        initial_metrics = await self.get_metrics()
        scenario_config = initial_metrics.get(scenario_id, {})
        min_limit = scenario_config.get('min', 0)
        max_limit = scenario_config.get('max', 0)
        
        logger.info(f"场景配置：min={min_limit}, max={max_limit}")
        
        violations = []  # 记录违规情况
        max_observed_min = 0  # 观察到的最大min使用量
        max_observed_total = 0  # 观察到的最大总使用量
        
        for round_num in range(rounds):
            logger.info(f"\n=== 第 {round_num + 1} 轮测试 ===")
            
            # 发送高并发请求
            tasks = []
            for i in range(concurrent_count):
                task = self.send_request(scenario_id, i + 1)
                tasks.append(task)
            
            # 等待所有请求完成
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # 立即获取峰值指标
            await asyncio.sleep(0.1)  # 短暂等待让指标更新
            peak_metrics = await self.get_metrics()
            scenario_peak = peak_metrics.get(scenario_id, {})
            
            current_total = scenario_peak.get('current', 0)
            current_self = scenario_peak.get('self_usage', 0)
            current_borrowed = scenario_peak.get('borrowed_from_others', 0)
            
            # 记录最大值
            max_observed_min = max(max_observed_min, current_self)
            max_observed_total = max(max_observed_total, current_total)
            
            # 检查是否违规
            if current_self > min_limit:
                violation = {
                    "round": round_num + 1,
                    "min_limit": min_limit,
                    "observed_min": current_self,
                    "violation_amount": current_self - min_limit,
                    "total_usage": current_total,
                    "borrowed_usage": current_borrowed
                }
                violations.append(violation)
                logger.error(f"❌ 发现违规：min使用量 {current_self} 超过限制 {min_limit}")
            
            # 统计成功请求
            successful_requests = [r for r in results if isinstance(r, dict) and r.get("success")]
            failed_requests = [r for r in results if isinstance(r, dict) and not r.get("success")]
            
            logger.info(f"第 {round_num + 1} 轮结果：")
            logger.info(f"  成功请求: {len(successful_requests)}")
            logger.info(f"  失败请求: {len(failed_requests)}")
            logger.info(f"  峰值总使用量: {current_total}")
            logger.info(f"  峰值min使用量: {current_self}")
            logger.info(f"  峰值借用量: {current_borrowed}")
            
            # 等待请求完成并释放
            await asyncio.sleep(6)  # 等待请求处理完成
            
            # 获取释放后指标
            after_metrics = await self.get_metrics()
            after_scenario = after_metrics.get(scenario_id, {})
            logger.info(f"  释放后使用量: {after_scenario.get('current', 0)}")
        
        return {
            "scenario_id": scenario_id,
            "concurrent_count": concurrent_count,
            "rounds": rounds,
            "min_limit": min_limit,
            "max_limit": max_limit,
            "max_observed_min": max_observed_min,
            "max_observed_total": max_observed_total,
            "violations": violations,
            "violation_count": len(violations),
            "test_passed": len(violations) == 0
        }
    
    async def test_rapid_release_scenario(self, scenario_id: str):
        """测试快速释放场景"""
        logger.info(f"\n{'='*60}")
        logger.info(f"测试快速释放场景：{scenario_id}")
        logger.info(f"{'='*60}")
        
        # 模拟用户描述的场景：min=5，快速释放，多轮请求
        result = await self.test_high_concurrency_atomic(scenario_id, 20, 10)
        
        # 分析结果
        logger.info(f"\n{'='*40}")
        logger.info("测试结果分析")
        logger.info(f"{'='*40}")
        
        logger.info(f"场景: {result['scenario_id']}")
        logger.info(f"配置限制: min={result['min_limit']}, max={result['max_limit']}")
        logger.info(f"观察到的最大min使用量: {result['max_observed_min']}")
        logger.info(f"观察到的最大总使用量: {result['max_observed_total']}")
        logger.info(f"违规次数: {result['violation_count']}")
        
        if result['test_passed']:
            logger.info("✅ 测试通过！原子性修复成功，min使用量始终未超过限制")
        else:
            logger.error("❌ 测试失败！仍然存在min使用量超过限制的情况")
            logger.error("违规详情:")
            for violation in result['violations']:
                logger.error(f"  第{violation['round']}轮: {violation['observed_min']}/{violation['min_limit']} (超出{violation['violation_amount']})")
        
        return result

async def main():
    """主测试函数"""
    async with AtomicFixTester() as tester:
        # 首先检查服务是否可用
        try:
            metrics = await tester.get_metrics()
            if not metrics:
                logger.error("无法连接到服务，请确保服务正在运行")
                return
            logger.info("服务连接正常，开始原子性测试...")
        except Exception as e:
            logger.error(f"服务连接失败: {e}")
            return
        
        # 测试不同场景
        test_scenarios = ["S1", "S3", "S4"]  # 选择几个有代表性的场景
        
        all_results = {}
        
        for scenario in test_scenarios:
            if scenario in metrics:
                logger.info(f"\n开始测试场景 {scenario}...")
                result = await tester.test_rapid_release_scenario(scenario)
                all_results[scenario] = result
            else:
                logger.warning(f"场景 {scenario} 不存在，跳过测试")
        
        # 保存测试结果
        with open("atomic_fix_test_result.json", "w", encoding="utf-8") as f:
            json.dump(all_results, f, indent=2, ensure_ascii=False)
        
        # 总结
        logger.info(f"\n{'='*60}")
        logger.info("总体测试结果")
        logger.info(f"{'='*60}")
        
        total_violations = sum(result['violation_count'] for result in all_results.values())
        passed_scenarios = sum(1 for result in all_results.values() if result['test_passed'])
        total_scenarios = len(all_results)
        
        logger.info(f"测试场景数: {total_scenarios}")
        logger.info(f"通过场景数: {passed_scenarios}")
        logger.info(f"总违规次数: {total_violations}")
        
        if total_violations == 0:
            logger.info("🎉 所有测试通过！原子性修复完全成功！")
        else:
            logger.error(f"⚠️  发现 {total_violations} 次违规，需要进一步优化")
        
        logger.info("\n测试完成，详细结果已保存到 atomic_fix_test_result.json")

if __name__ == "__main__":
    asyncio.run(main())
