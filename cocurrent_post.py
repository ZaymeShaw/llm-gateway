import asyncio
import aiohttp
import time
import argparse
from typing import List, Dict, Any, Optional
import json
from dataclasses import dataclass
import yaml


@dataclass
class EndpointConfig:
    """接口配置"""
    name: str
    endpoint: str
    method: [str, Any] = None
    headers: Dict[str, str] = None
    concurrent: int = 10
    total_requests: int = 100
    timeout: int = 30
    request_data: Optional[Dict[str, Any]] = None


class LoadTester:
    def __init__(self, base_url: str, endpoints: List[EndpointConfig]):
        self.base_url = base_url.rstrip('/')
        self.endpoints = endpoints

        # 统计数据 - 按接口分别统计
        self.results = {}
        self.stats = {}

        for endpoint in endpoints:
            self.results[endpoint.name] = []
            self.stats[endpoint.name] = {
                'success_count': 0,
                'error_count': 0,
                'start_time': None,
                'end_time': None,
                'completed_requests': 0
            }

    async def send_request(self, session: aiohttp.ClientSession,
                           endpoint: EndpointConfig, request_id: int) -> Dict[str, Any]:
        """发送单个请求"""
        start_time = time.time()
        url = f"{self.base_url}{endpoint.endpoint}"

        try:
            # 根据HTTP方法发送请求
            if endpoint.method.upper() == "GET":
                async with session.get(
                        url,
                        headers=endpoint.headers,
                        timeout=aiohttp.ClientTimeout(total=endpoint.timeout)
                ) as response:
                    end_time = time.time()
                    response_time = (end_time - start_time) * 1000

                    result = {
                        "request_id": request_id,
                        "endpoint": endpoint.name,
                        "status_code": response.status,
                        "response_time": response_time,
                        "success": 200 <= response.status < 300,
                        "error": None,
                        "timestamp": start_time
                    }
            else:
                async with session.request(
                        endpoint.method.upper(),
                        url,
                        json=endpoint.request_data,
                        headers=endpoint.headers,
                        timeout=aiohttp.ClientTimeout(total=endpoint.timeout)
                ) as response:
                    end_time = time.time()
                    response_time = (end_time - start_time) * 1000

                    result = {
                        "request_id": request_id,
                        "endpoint": endpoint.name,
                        "status_code": response.status,
                        "response_time": response_time,
                        "success": 200 <= response.status < 300,
                        "error": None,
                        "timestamp": start_time
                    }

            # 更新统计
            if result["success"]:
                self.stats[endpoint.name]['success_count'] += 1
            else:
                self.stats[endpoint.name]['error_count'] += 1

            return result

        except asyncio.TimeoutError:
            end_time = time.time()
            response_time = (end_time - start_time) * 1000
            self.stats[endpoint.name]['error_count'] += 1
            return {
                "request_id": request_id,
                "endpoint": endpoint.name,
                "status_code": 0,
                "response_time": response_time,
                "success": False,
                "error": "Timeout",
                "timestamp": start_time
            }
        except Exception as e:
            end_time = time.time()
            response_time = (end_time - start_time) * 1000
            self.stats[endpoint.name]['error_count'] += 1
            return {
                "request_id": request_id,
                "endpoint": endpoint.name,
                "status_code": 0,
                "response_time": response_time,
                "success": False,
                "error": str(e),
                "timestamp": start_time
            }

    async def continuous_requests(self, session: aiohttp.ClientSession,
                                  endpoint: EndpointConfig, semaphore: asyncio.Semaphore):
        """连续发送请求，完成一个立即开始下一个"""
        request_id = 0

        while self.stats[endpoint.name]['completed_requests'] < endpoint.total_requests:
            async with semaphore:  # 控制并发数
                if self.stats[endpoint.name]['completed_requests'] >= endpoint.total_requests:
                    break

                current_request_id = request_id
                request_id += 1
                self.stats[endpoint.name]['completed_requests'] += 1

                # 发送请求
                result = await self.send_request(session, endpoint, current_request_id)
                self.results[endpoint.name].append(result)

                # 实时显示进度
                completed = self.stats[endpoint.name]['completed_requests']
                if completed % max(1, endpoint.total_requests // 10) == 0:
                    print(f"[{endpoint.name}] 已完成 {completed}/{endpoint.total_requests} 请求")

    async def run_endpoint_test(self, session: aiohttp.ClientSession, endpoint: EndpointConfig):
        """运行单个接口的压力测试"""
        print(f"开始测试接口: {endpoint.name}")
        print(f"  URL: {self.base_url}{endpoint.endpoint}")
        print(f"  并发数: {endpoint.concurrent}")
        print(f"  总请求数: {endpoint.total_requests}")

        self.stats[endpoint.name]['start_time'] = time.time()

        # 创建信号量控制并发
        semaphore = asyncio.Semaphore(endpoint.concurrent)

        # 创建多个协程来维持连续的并发请求
        tasks = []
        for _ in range(endpoint.concurrent):
            task = asyncio.create_task(
                self.continuous_requests(session, endpoint, semaphore)
            )
            tasks.append(task)

        # 等待所有任务完成
        await asyncio.gather(*tasks)

        self.stats[endpoint.name]['end_time'] = time.time()
        print(f"[{endpoint.name}] 测试完成!")

    async def run_test(self):
        """运行所有接口的压力测试"""
        print("开始多接口压力测试...")
        print("=" * 60)

        # 计算总连接数
        total_concurrent = sum(ep.concurrent for ep in self.endpoints)

        # 创建HTTP会话
        connector = aiohttp.TCPConnector(
            limit=total_concurrent * 2,
            limit_per_host=total_concurrent
        )

        async with aiohttp.ClientSession(connector=connector) as session:
            # 为每个接口创建独立的测试任务
            tasks = []
            for endpoint in self.endpoints:
                task = asyncio.create_task(self.run_endpoint_test(session, endpoint))
                tasks.append(task)

            # 并发执行所有接口测试
            await asyncio.gather(*tasks)

    def print_statistics(self):
        """打印测试统计信息"""
        print("" + " = " * 80)
        print("压力测试结果统计")
        print("=" * 80)

        for endpoint in self.endpoints:
            name = endpoint.name
        stats = self.stats[name]
        results = self.results[name]

        if not results:
            print(f"{name}: 没有测试结果")
            return

        total_time = stats['end_time'] - stats['start_time']
        response_times = [r["response_time"] for r in results if r["success"]]

        print(f"接口: {name}")
        print("-" * 40)
        print(f"总请求数: {endpoint.total_requests}")
        print(f"成功请求: {stats['success_count']}")
        print(f"失败请求: {stats['error_count']}")
        print(f"成功率: {stats['success_count'] / endpoint.total_requests * 100:.2f}%")
        print(f"总耗时: {total_time:.2f}秒")
        print(f"QPS: {endpoint.total_requests / total_time:.2f}")

        if response_times:
            print(f"响应时间统计(毫秒):")
        print(f"  平均: {sum(response_times) / len(response_times):.2f}")
        print(f"  最小: {min(response_times):.2f}")
        print(f"  最大: {max(response_times):.2f}")

        # 计算百分位数
        sorted_times = sorted(response_times)
        if len(sorted_times) > 0:
            p50 = sorted_times[int(len(sorted_times) * 0.5)]
        p90 = sorted_times[int(len(sorted_times) * 0.9)]
        p95 = sorted_times[int(len(sorted_times) * 0.95)]
        p99 = sorted_times[int(len(sorted_times) * 0.99)]

        print(f"  P50: {p50:.2f}")
        print(f"  P90: {p90:.2f}")
        print(f"  P95: {p95:.2f}")
        print(f"  P99: {p99:.2f}")

        # 显示错误统计
        if stats['error_count'] > 0:
            print(f"错误统计:")
        error_types = {}
        for result in results:
            if not result["success"] and result["error"]:
                error_type = result["error"]
                error_types[error_type] = error_types.get(error_type, 0) + 1

        for error, count in error_types.items():
            print(f"  {error}: {count}次")

    def save_results(self, output):
        with open(output, 'w', encoding='utf-8') as f:
            f.write(json.dumps(self.results, indent=4, ensure_ascii=False))


def save_results(self, filename: str = "multi_load_test_results.json"):
    """保存测试结果到文件"""
    test_summary = {
        "test_config": {
            "base_url": self.base_url,
            "endpoints": [
                {
                    "name": ep.name,
                    "endpoint": ep.endpoint,
                    "method": ep.method,
                    "concurrent": ep.concurrent,
                    "total_requests": ep.total_requests,
                    "request_data": ep.request_data
                } for ep in self.endpoints
            ]
        },
        "summary": {},
        "detailed_results": self.results
    }

    # 添加每个接口的汇总统计
    for endpoint in self.endpoints:
        name = endpoint.name
        stats = self.stats[name]
        if stats['end_time'] and stats['start_time']:
            test_duration = stats['end_time'] - stats['start_time']
            test_summary["summary"][name] = {
                "success_count": stats['success_count'],
                "error_count": stats['error_count'],
                "success_rate": stats['success_count'] / endpoint.total_requests * 100,
                "qps": endpoint.total_requests / test_duration,
                "test_duration": test_duration
            }

    with open(filename, 'w', encoding='utf-8') as f:
        json.dump(test_summary, f, ensure_ascii=False, indent=2)

    print(f"\n测试结果已保存到: {filename}")


def load_config_from_yaml(config_file: str) -> List[EndpointConfig]:
    """从YAML配置文件加载接口配置"""
    with open(config_file, 'r', encoding='utf-8') as f:
        config = yaml.safe_load(f)

    endpoints = []
    for ep_config in config.get('endpoints', []):
        endpoint = EndpointConfig(
            name=ep_config['name'],
            endpoint=ep_config['endpoint'],
            method=ep_config.get('method', 'POST'),
            request_data=ep_config.get('request_data'),
            headers=ep_config.get('headers'),
            concurrent=ep_config.get('concurrent', 10),
            total_requests=ep_config.get('total_requests', 100),
            timeout=ep_config.get('timeout', 30)
        )
        endpoints.append(endpoint)

    return endpoints


def create_default_config():
    """创建默认配置示例"""
    default_config = {
        'endpoints': [
            {
                'name': 'gateway_infer',
                'endpoint': '/gateway/infer',
                'method': 'POST',
                'request_data': {
                    'prompt': 'This is a test for S1',
                    'scenario_id': 'S1',
                    'stream': False
                },
                'headers': {
                    'Content-Type': 'application/json'
                },
                'concurrent': 10,
                'total_requests': 100,
                'timeout': 30
            },
            {
                'name': 'health_check',
                'endpoint': '/health',
                'method': 'GET',
                'concurrent': 5,
                'total_requests': 50,
                'timeout': 10
            },
            {
                'name': 'another_api',
                'endpoint': '/api/v1/test',
                'method': 'POST',
                'request_data': {
                    'test_param': 'test_value',
                    'number': 123
                },
                'concurrent': 15,
                'total_requests': 200,
                'timeout': 30
            }
        ]
    }

    with open('load_test_config.yaml', 'w', encoding='utf-8') as f:
        yaml.dump(default_config, f, default_flow_style=False, allow_unicode=True)

    print("已创建默认配置文件: load_test_config.yaml")


async def main():
    parser = argparse.ArgumentParser(description='多接口异步压力测试工具')
    parser.add_argument('--url', '-u', default='http://localhost:8000',
                        help='目标服务器URL (例如: http://localhost:8080)')
    parser.add_argument('--config', '-c', help='配置文件路径 (YAML格式)')
    parser.add_argument('--output', '-o', help='结果输出文件名 (可选)')
    parser.add_argument('--create-config', action='store_true',
                        help='创建默认配置文件示例')

    args = parser.parse_args()

    if args.create_config:
        create_default_config()
        return

    # 加载配置
    if args.config:
        try:
            endpoints = load_config_from_yaml(args.config)
        except Exception as e:
            print(f"加载配置文件失败: {e}")
            return
    else:
        # 使用默认配置
        endpoints = [
            EndpointConfig(
                name="gateway_infer",
                endpoint="/gateway/infer",
                method="POST",
                request_data={"prompt": "This is a test for S1", "scenario_id": "S1", "stream": False},
                concurrent=10,
                total_requests=100
            ),
            EndpointConfig(
                name="health_check",
                endpoint="/health",
                method="GET",
                concurrent=5,
                total_requests=50
            )
        ]

    # 创建压测实例
    tester = LoadTester(base_url=args.url, endpoints=endpoints)

    try:
        # 运行测试
        await tester.run_test()

        # 打印统计信息
        tester.print_statistics()

        # 保存结果
        if args.output:
            tester.save_results(args.output)
        else:
            tester.save_results()

    except KeyboardInterrupt:
        print("测试被用户中断")
    except Exception as e:
        print(f"测试过程中发生错误: {e}")


if __name__ == "__main__":
    asyncio.run(main())
