#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
测试比例分配修复的脚本
验证在高并发情况下，min和extra的分配是否按照合理比例进行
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

class ProportionalAllocationTester:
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
            "user_prompt": f"测试请求 {request_id}",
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
    
    async def test_scenario_burst(self, scenario_id: str, burst_size: int, delay_between_bursts: float = 0.1):
        """测试场景的突发请求"""
        logger.info(f"开始测试场景 {scenario_id}，突发大小: {burst_size}")
        
        # 获取初始指标
        initial_metrics = await self.get_metrics()
        logger.info(f"初始指标: {json.dumps(initial_metrics.get(scenario_id, {}), indent=2, ensure_ascii=False)}")
        
        # 发送突发请求
        tasks = []
        for i in range(burst_size):
            task = self.send_request(scenario_id, i + 1)
            tasks.append(task)
        
        # 等待所有请求完成
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # 等待一小段时间让指标更新
        await asyncio.sleep(delay_between_bursts)
        
        # 获取峰值指标
        peak_metrics = await self.get_metrics()
        logger.info(f"峰值指标: {json.dumps(peak_metrics.get(scenario_id, {}), indent=2, ensure_ascii=False)}")
        
        # 分析结果
        successful_requests = [r for r in results if isinstance(r, dict) and r.get("success")]
        failed_requests = [r for r in results if isinstance(r, dict) and not r.get("success")]
        
        logger.info(f"成功请求: {len(successful_requests)}, 失败请求: {len(failed_requests)}")
        
        return {
            "scenario_id": scenario_id,
            "burst_size": burst_size,
            "successful_count": len(successful_requests),
            "failed_count": len(failed_requests),
            "initial_metrics": initial_metrics.get(scenario_id, {}),
            "peak_metrics": peak_metrics.get(scenario_id, {}),
            "results": results
        }
    
    async def test_proportional_allocation_issue(self):
        """测试比例分配问题的核心场景"""
        logger.info("=" * 60)
        logger.info("开始测试比例分配问题修复")
        logger.info("=" * 60)
        
        scenario_id = "S1"  # S1: min=10, extra=10, overflow_to_scenario=S2
        
        # 第一阶段：发送20个并发请求（应该填满S1的容量）
        logger.info("\n第一阶段：发送20个并发请求")
        phase1_result = await self.test_scenario_burst(scenario_id, 20, 0.5)
        
        # 等待第一批请求完成（模拟请求处理时间）
        logger.info("等待第一批请求完成...")
        await asyncio.sleep(6)  # 等待6秒，确保请求完成并释放
        
        # 获取释放后的指标
        after_release_metrics = await self.get_metrics()
        logger.info(f"释放后指标: {json.dumps(after_release_metrics.get(scenario_id, {}), indent=2, ensure_ascii=False)}")
        
        # 第二阶段：再次发送20个并发请求（测试比例分配）
        logger.info("\n第二阶段：再次发送20个并发请求（测试比例分配）")
        phase2_result = await self.test_scenario_burst(scenario_id, 20, 0.5)
        
        # 分析比例分配是否正确
        self.analyze_proportional_allocation(phase1_result, phase2_result, after_release_metrics)
        
        return {
            "phase1": phase1_result,
            "phase2": phase2_result,
            "after_release_metrics": after_release_metrics
        }
    
    def analyze_proportional_allocation(self, phase1_result: Dict, phase2_result: Dict, after_release_metrics: Dict):
        """分析比例分配是否正确"""
        logger.info("\n" + "=" * 40)
        logger.info("比例分配分析")
        logger.info("=" * 40)
        
        scenario_id = phase1_result["scenario_id"]
        
        # 分析第一阶段
        phase1_peak = phase1_result["peak_metrics"]
        logger.info(f"第一阶段峰值使用情况:")
        logger.info(f"  总使用量: {phase1_peak.get('current', 0)}")
        logger.info(f"  自身使用量: {phase1_peak.get('self_usage', 0)}")
        logger.info(f"  借用量: {phase1_peak.get('borrowed_from_others', 0)}")
        logger.info(f"  min容量: {phase1_peak.get('min', 0)}")
        logger.info(f"  max容量: {phase1_peak.get('max', 0)}")
        
        # 分析释放后状态
        after_release = after_release_metrics.get(scenario_id, {})
        logger.info(f"\n释放后使用情况:")
        logger.info(f"  总使用量: {after_release.get('current', 0)}")
        logger.info(f"  自身使用量: {after_release.get('self_usage', 0)}")
        logger.info(f"  借用量: {after_release.get('borrowed_from_others', 0)}")
        
        # 分析第二阶段
        phase2_peak = phase2_result["peak_metrics"]
        logger.info(f"\n第二阶段峰值使用情况:")
        logger.info(f"  总使用量: {phase2_peak.get('current', 0)}")
        logger.info(f"  自身使用量: {phase2_peak.get('self_usage', 0)}")
        logger.info(f"  借用量: {phase2_peak.get('borrowed_from_others', 0)}")
        
        # 计算比例
        min_capacity = phase2_peak.get('min', 10)
        max_capacity = phase2_peak.get('max', 20)
        total_usage = phase2_peak.get('current', 0)
        self_usage = phase2_peak.get('self_usage', 0)
        borrowed_usage = phase2_peak.get('borrowed_from_others', 0)
        
        if total_usage > 0:
            expected_min_ratio = min_capacity / max_capacity
            actual_min_ratio = self_usage / total_usage
            
            logger.info(f"\n比例分析:")
            logger.info(f"  期望min比例: {expected_min_ratio:.2%}")
            logger.info(f"  实际min比例: {actual_min_ratio:.2%}")
            logger.info(f"  比例差异: {abs(expected_min_ratio - actual_min_ratio):.2%}")
            
            # 判断是否修复了问题
            if abs(expected_min_ratio - actual_min_ratio) < 0.1:  # 10%的容差
                logger.info("✅ 比例分配正常，问题已修复！")
            else:
                logger.warning("❌ 比例分配仍有问题，需要进一步调整")
        else:
            logger.warning("⚠️  第二阶段没有成功的请求，无法分析比例")

async def main():
    """主测试函数"""
    async with ProportionalAllocationTester() as tester:
        # 首先检查服务是否可用
        try:
            metrics = await tester.get_metrics()
            if not metrics:
                logger.error("无法连接到服务，请确保服务正在运行")
                return
            logger.info("服务连接正常，开始测试...")
        except Exception as e:
            logger.error(f"服务连接失败: {e}")
            return
        
        # 执行比例分配测试
        result = await tester.test_proportional_allocation_issue()
        
        # 保存测试结果
        with open("proportional_allocation_test_result.json", "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2, ensure_ascii=False)
        
        logger.info("\n测试完成，结果已保存到 proportional_allocation_test_result.json")

if __name__ == "__main__":
    asyncio.run(main())
