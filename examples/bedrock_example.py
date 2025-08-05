"""
AWS Bedrock integration example for LLM Queue Task Manager.

This example demonstrates how to use the queue system with AWS Bedrock
for processing Claude model requests.
"""

import asyncio
import logging
import os
from llm_queue_manager import (
    RedisQueueManager,
    RedisBatchProcessor,
    QueuedRequest
)
from llm_queue_manager.processors.examples import BedrockProcessor

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

async def main():
    """Main Bedrock example function."""
    print("🚀 Starting AWS Bedrock Queue Example")
    
    # Check for AWS credentials
    if not os.getenv('AWS_ACCESS_KEY_ID') and not os.getenv('AWS_PROFILE'):
        print("⚠️  Warning: No AWS credentials found. Make sure to configure AWS credentials.")
        print("   You can use: aws configure, environment variables, or IAM roles")
    
    try:
        # Initialize Bedrock processor
        print("🔧 Initializing Bedrock processor...")
        processor = BedrockProcessor(region_name='us-east-1')
        
        # Test processor health
        health = await processor.health_check()
        if health['status'] != 'healthy':
            print(f"❌ Bedrock processor health check failed: {health.get('error', 'Unknown error')}")
            return
        
        print("✅ Bedrock processor initialized and healthy")
        
        # Initialize queue system
        queue_manager = RedisQueueManager()
        batch_processor = RedisBatchProcessor(processor, queue_manager)
        
        # Start processing
        print("📋 Starting batch processor...")
        await batch_processor.start_processing()
        
        # Example requests for different Claude models
        test_requests = [
            {
                'messages': [
                    {
                        'role': 'user',
                        'content': [{'text': 'Explain quantum computing in simple terms.'}]
                    }
                ],
                'model': 'claude-3-haiku',
                'max_tokens': 500,
                'temperature': 0.7
            },
            {
                'messages': [
                    {
                        'role': 'user',
                        'content': [{'text': 'Write a Python function to calculate fibonacci numbers with memoization.'}]
                    }
                ],
                'model': 'claude-3-sonnet',
                'max_tokens': 1000,
                'temperature': 0.3
            },
            {
                'messages': [
                    {
                        'role': 'user',
                        'content': [{'text': 'Analyze the philosophical implications of artificial intelligence and consciousness. Discuss various perspectives from different schools of thought.'}]
                    }
                ],
                'system': [{'text': 'You are a philosophy professor specializing in AI ethics and consciousness studies.'}],
                'model': 'claude-3-opus',
                'max_tokens': 2000,
                'temperature': 0.8
            }
        ]
        
        submitted_ids = []
        
        print(f"\n📤 Submitting {len(test_requests)} Bedrock requests...")
        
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
                
                model = request_data.get('model', 'claude-3-sonnet')
                print(f"  ✅ Request {i+1} submitted: {request_id[:8]}... "
                      f"(model: {model}, type: {request.task_type.value}, tokens: {estimated_tokens})")
                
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
                    print(f"    Response Length: {len(result.get('response', ''))}")
                    print(f"    Token Usage: {result.get('usage', {})}")
                    print(f"    Response Preview: {result.get('response', '')[:200]}...")
                    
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
        
        # Show per-model statistics
        print("\n📈 Per-Priority Statistics:")
        for task_type in ['low', 'medium', 'long']:
            completed = final_metrics.get(f'{task_type}_completed', 0)
            failed = final_metrics.get(f'{task_type}_failed', 0)
            total = completed + failed
            if total > 0:
                success_rate = (completed / total) * 100
                print(f"  {task_type.upper()}: {completed}/{total} successful ({success_rate:.1f}%)")
        
    except KeyboardInterrupt:
        print("\n⏹️  Interrupted by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        logger.exception("Error in Bedrock example")
    finally:
        # Clean up
        print("\n🧹 Cleaning up...")
        try:
            await batch_processor.stop_processing()
        except:
            pass
        print("✅ Bedrock example completed")

if __name__ == "__main__":
    asyncio.run(main())

