#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
快速验证比例分配修复的脚本
"""

import asyncio
import aiohttp
import json

async def quick_test():
    """快速测试比例分配是否正常"""
    base_url = "http://localhost:8000"
    
    async with aiohttp.ClientSession() as session:
        # 检查服务状态
        try:
            async with session.get(f"{base_url}/health") as response:
                health = await response.json()
                print(f"服务状态: {health}")
                if health.get('status') != 'healthy':
                    print("⚠️ 服务状态异常，可能影响测试结果")
        except Exception as e:
            print(f"❌ 无法连接到服务: {e}")
            return
        
        # 获取初始指标
        try:
            async with session.get(f"{base_url}/metrics") as response:
                initial_metrics = await response.json()
                s1_initial = initial_metrics.get('S1', {})
                print(f"\n初始S1指标: {json.dumps(s1_initial, indent=2, ensure_ascii=False)}")
        except Exception as e:
            print(f"❌ 获取初始指标失败: {e}")
            return
        
        # 发送测试请求
        print("\n🚀 发送10个并发请求到S1...")
        tasks = []
        for i in range(10):
            task = session.post(f"{base_url}/gateway/infer", json={
                "scenario_id": "S1",
                "user_prompt": f"测试请求 {i+1}",
                "stream": False
            })
            tasks.append(task)
        
        # 等待请求完成
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        
        # 统计结果
        success_count = 0
        for resp in responses:
            if hasattr(resp, 'status') and resp.status == 200:
                success_count += 1
        
        print(f"✅ 成功请求: {success_count}/10")
        
        # 获取峰值指标
        await asyncio.sleep(0.5)  # 等待指标更新
        try:
            async with session.get(f"{base_url}/metrics") as response:
                peak_metrics = await response.json()
                s1_peak = peak_metrics.get('S1', {})
                print(f"\n峰值S1指标: {json.dumps(s1_peak, indent=2, ensure_ascii=False)}")
                
                # 分析比例
                total_usage = s1_peak.get('current', 0)
                self_usage = s1_peak.get('self_usage', 0)
                borrowed_usage = s1_peak.get('borrowed_from_others', 0)
                min_capacity = s1_peak.get('min', 10)
                max_capacity = s1_peak.get('max', 20)
                
                if total_usage > 0:
                    expected_min_ratio = min_capacity / max_capacity
                    actual_min_ratio = self_usage / total_usage
                    
                    print(f"\n📊 比例分析:")
                    print(f"  期望min比例: {expected_min_ratio:.1%}")
                    print(f"  实际min比例: {actual_min_ratio:.1%}")
                    print(f"  比例差异: {abs(expected_min_ratio - actual_min_ratio):.1%}")
                    
                    if abs(expected_min_ratio - actual_min_ratio) < 0.2:  # 20%容差
                        print("✅ 比例分配正常！")
                    else:
                        print("⚠️ 比例分配可能存在问题")
                else:
                    print("⚠️ 没有活跃的请求，无法分析比例")
                    
        except Exception as e:
            print(f"❌ 获取峰值指标失败: {e}")

if __name__ == "__main__":
    print("🔍 快速验证比例分配修复...")
    asyncio.run(quick_test())
