"""
OpenAI integration example for LLM Queue Task Manager.

This example demonstrates how to use the queue system with OpenAI
for processing GPT model requests with function calling.
"""

import asyncio
import logging
import os
from llm_queue_manager import (
    RedisQueueManager,
    RedisBatchProcessor,
    QueuedRequest
)
from llm_queue_manager.processors.examples import OpenAIProcessor

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

async def main():
    """Main OpenAI example function."""
    print("🚀 Starting OpenAI Queue Example")
    
    # Check for OpenAI API key
    api_key = os.getenv('OPENAI_API_KEY')
    if not api_key:
        print("⚠️  Warning: OPENAI_API_KEY environment variable not found.")
        print("   Please set your OpenAI API key to run this example.")
        return
    
    try:
        # Initialize OpenAI processor
        print("🔧 Initializing OpenAI processor...")
        processor = OpenAIProcessor(api_key=api_key)
        
        # Test processor health
        health = await processor.health_check()
        if health['status'] != 'healthy':
            print(f"❌ OpenAI processor health check failed: {health.get('error', 'Unknown error')}")
            return
        
        print("✅ OpenAI processor initialized and healthy")
        
        # Initialize queue system
        queue_manager = RedisQueueManager()
        batch_processor = RedisBatchProcessor(processor, queue_manager)
        
        # Start processing
        print("📋 Starting batch processor...")
        await batch_processor.start_processing()
        
        # Example function for function calling
        weather_function = {
            "name": "get_weather",
            "description": "Get the current weather for a location",
            "parameters": {
                "type": "object",
                "properties": {
                    "location": {
                        "type": "string",
                        "description": "The city and state, e.g. San Francisco, CA"
                    },
                    "unit": {
                        "type": "string",
                        "enum": ["celsius", "fahrenheit"],
                        "description": "The temperature unit"
                    }
                },
                "required": ["location"]
            }
        }
        
        # Example requests for different GPT models and features
        test_requests = [
            {
                'messages': [
                    {'role': 'user', 'content': 'Explain the concept of machine learning in simple terms.'}
                ],
                'model': 'gpt-3.5-turbo',
                'max_tokens': 300,
                'temperature': 0.7
            },
            {
                'messages': [
                    {'role': 'user', 'content': 'Write a Python function to implement binary search with detailed comments.'}
                ],
                'model': 'gpt-4',
                'max_tokens': 800,
                'temperature': 0.3
            },
            {
                'messages': [
                    {'role': 'user', 'content': 'What\'s the weather like in San Francisco, CA?'}
                ],
                'model': 'gpt-3.5-turbo',
                'max_tokens': 200,
                'temperature': 0.5,
                'tools': [
                    {
                        'type': 'function',
                        'function': weather_function
                    }
                ]
            },
            {
                'messages': [
                    {'role': 'system', 'content': 'You are a helpful coding assistant.'},
                    {'role': 'user', 'content': 'Create a comprehensive REST API design for a task management system. Include endpoints, request/response formats, and error handling.'}
                ],
                'model': 'gpt-4',
                'max_tokens': 1500,
                'temperature': 0.4
            }
        ]
        
        submitted_ids = []
        
        print(f"\n📤 Submitting {len(test_requests)} OpenAI requests...")
        
        for i, request_data in enumerate(test_requests):
            try:
                # Estimate tokens
                estimated_tokens = await processor.estimate_tokens(request_data)
                
                # Create queued request
                request = QueuedRequest.create(
                    request_data=request_data,
                    estimated_tokens=estimated_tokens
                )
                
                # Submit to queue
                request_id = await queue_manager.add_request(request)
                submitted_ids.append(request_id)
                
                model = request_data.get('model', 'gpt-3.5-turbo')
                has_tools = 'tools' in request_data or 'functions' in request_data
                tools_info = " (with function calling)" if has_tools else ""
                
                print(f"  ✅ Request {i+1} submitted: {request_id[:8]}... "
                      f"(model: {model}, type: {request.task_type.value}, tokens: {estimated_tokens}){tools_info}")
                
            except Exception as e:
                print(f"  ❌ Failed to submit request {i+1}: {e}")
        
        if not submitted_ids:
            print("❌ No requests were submitted successfully")
            return
        
        # Monitor processing
        print(f"\n📊 Monitoring processing of {len(submitted_ids)} requests...")
        completed_requests = set()
        
        while len(completed_requests) < len(submitted_ids):
            await asyncio.sleep(3)
            
            # Check status of all requests
            for request_id in submitted_ids:
                if request_id in completed_requests:
                    continue
                    
                status = await queue_manager.get_request_status(request_id)
                if status and status.get('status') in ['completed', 'failed']:
                    completed_requests.add(request_id)
                    
                    if status.get('status') == 'completed':
                        print(f"  ✅ Request {request_id[:8]}... completed")
                    else:
                        error = status.get('error', 'Unknown error')
                        print(f"  ❌ Request {request_id[:8]}... failed: {error}")
            
            # Show progress
            progress = len(completed_requests)
            total = len(submitted_ids)
            print(f"  📈 Progress: {progress}/{total} completed")
            
            # Show queue metrics
            metrics = queue_manager.get_metrics()
            processor_status = batch_processor.get_processor_status()
            
            print(f"  📊 Queue: {metrics.get('total_in_queue', 0)} pending, "
                  f"{metrics.get('total_processing', 0)} processing")
            print(f"  🔄 Processor: {processor_status.get('current_task_type', 'idle')} "
                  f"(health: {processor_status.get('health_status', 'unknown')})")
        
        print("\n🎉 All requests completed!")
        
        # Show detailed results
        print("\n📋 Detailed Results:")
        for i, request_id in enumerate(submitted_ids):
            status = await queue_manager.get_request_status(request_id)
            if not status:
                continue
                
            print(f"\n  Request {i+1} ({request_id[:8]}...):")
            print(f"    Status: {status.get('status', 'unknown')}")
            print(f"    Task Type: {status.get('task_type', 'unknown')}")
            print(f"    Processing Time: {status.get('processing_time_seconds', 0):.2f}s")
            
            if status.get('status') == 'completed' and status.get('result'):
                try:
                    import json
                    result = json.loads(status['result']) if isinstance(status['result'], str) else status['result']
                    
                    print(f"    Model: {result.get('model', 'unknown')}")
                    print(f"    Finish Reason: {result.get('finish_reason', 'unknown')}")
                    
                    # Show token usage
                    usage = result.get('usage', {})
                    if usage:
                        print(f"    Token Usage: {usage.get('prompt_tokens', 0)} prompt + "
                              f"{usage.get('completion_tokens', 0)} completion = "
                              f"{usage.get('total_tokens', 0)} total")
                    
                    # Show function calls if present
                    if 'tool_calls' in result:
                        print(f"    Function Calls: {len(result['tool_calls'])}")
                        for call in result['tool_calls']:
                            func_name = call.get('function', {}).get('name', 'unknown')
                            print(f"      - {func_name}")
                    
                    # Show response preview
                    response = result.get('response', '')
                    if response:
                        preview = response[:200] + "..." if len(response) > 200 else response
                        print(f"    Response Preview: {preview}")
                    
                except Exception as e:
                    print(f"    Result parsing error: {e}")
            
            elif status.get('status') == 'failed':
                print(f"    Error: {status.get('error', 'Unknown error')}")
        
        # Show final metrics
        print("\n📊 Final System Metrics:")
        final_metrics = queue_manager.get_metrics()
        final_processor_status = batch_processor.get_processor_status()
        
        print(f"  Total Requests Processed: {final_metrics.get('total_completed', 0) + final_metrics.get('total_failed', 0)}")
        print(f"  Success Rate: {final_metrics.get('success_rate_percent', 0):.1f}%")
        print(f"  Token Utilization: {final_metrics.get('token_usage', {}).get('utilization_percent', 0):.1f}%")
        print(f"  Processing Rate: {final_processor_status.get('processing_rate_per_minute', 0):.1f} req/min")
        
        # Show per-priority statistics
        print("\n📈 Per-Priority Statistics:")
        for task_type in ['low', 'medium', 'long']:
            completed = final_metrics.get(f'{task_type}_completed', 0)
            failed = final_metrics.get(f'{task_type}_failed', 0)
            total = completed + failed
            if total > 0:
                success_rate = (completed / total) * 100
                print(f"  {task_type.upper()}: {completed}/{total} successful ({success_rate:.1f}%)")
        
        # Show cost estimation (rough)
        print("\n💰 Rough Cost Estimation:")
        token_usage = final_metrics.get('token_usage', {})
        total_tokens = token_usage.get('current_usage', 0)
        
        # Rough pricing (as of 2024, prices may vary)
        gpt35_cost_per_1k = 0.002  # $0.002 per 1K tokens
        gpt4_cost_per_1k = 0.03    # $0.03 per 1K tokens
        
        estimated_cost = (total_tokens / 1000) * gpt35_cost_per_1k  # Assuming mostly GPT-3.5
        print(f"  Estimated Cost (GPT-3.5 rates): ${estimated_cost:.4f}")
        print(f"  Total Tokens Used: {total_tokens:,}")
        
    except KeyboardInterrupt:
        print("\n⏹️  Interrupted by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        logger.exception("Error in OpenAI example")
    finally:
        # Clean up
        print("\n🧹 Cleaning up...")
        try:
            await batch_processor.stop_processing()
        except:
            pass
        print("✅ OpenAI example completed")

if __name__ == "__main__":
    asyncio.run(main())
