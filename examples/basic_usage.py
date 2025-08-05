"""
Basic usage example for LLM Queue Task Manager.

This example demonstrates:
- Creating a simple processor
- Setting up the queue system
- Submitting requests
- Monitoring status
"""

import asyncio
import logging
from llm_queue_manager import (
    RedisQueueManager,
    RedisBatchProcessor,
    QueuedRequest,
    BaseRequestProcessor
)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class SimpleEchoProcessor(BaseRequestProcessor):
    """Simple processor that echoes the input with a delay."""
    
    async def process_request(self, request_data):
        """Process request by echoing input with simulated delay."""
        prompt = request_data.get('prompt', 'No prompt provided')
        delay = request_data.get('delay', 1)
        
        # Simulate processing time
        await asyncio.sleep(delay)
        
        return {
            'status': 'completed',
            'original_prompt': prompt,
            'response': f'Echo: {prompt}',
            'processing_time': delay
        }
    
    async def estimate_tokens(self, request_data):
        """Estimate tokens based on prompt length."""
        prompt = request_data.get('prompt', '')
        return len(prompt) * 10  # Simple estimation

async def main():
    """Main example function."""
    print("🚀 Starting LLM Queue Task Manager Basic Example")
    
    # Initialize components
    processor = SimpleEchoProcessor()
    queue_manager = RedisQueueManager()
    batch_processor = RedisBatchProcessor(processor, queue_manager)
    
    try:
        # Start the batch processor
        print("📋 Starting batch processor...")
        await batch_processor.start_processing()
        
        # Submit some test requests
        requests = [
            {'prompt': 'Hello, world!', 'delay': 0.5},
            {'prompt': 'This is a medium length prompt for testing', 'delay': 1.0},
            {'prompt': 'This is a much longer prompt that should be classified as a different priority level for testing the queue system', 'delay': 2.0},
        ]
        
        submitted_ids = []
        
        print(f"📤 Submitting {len(requests)} requests...")
        for i, request_data in enumerate(requests):
            # Create queued request
            request = QueuedRequest.create(
                request_data=request_data,
                estimated_tokens=await processor.estimate_tokens(request_data)
            )
            
            # Submit to queue
            request_id = await queue_manager.add_request(request)
            submitted_ids.append(request_id)
            
            print(f"  ✅ Request {i+1} submitted: {request_id[:8]}... "
                  f"(type: {request.task_type.value}, tokens: {request.estimated_tokens})")
        
        # Monitor processing
        print("\n📊 Monitoring processing...")
        completed_count = 0
        
        while completed_count < len(submitted_ids):
            await asyncio.sleep(2)
            
            # Check status of all requests
            for request_id in submitted_ids:
                status = await queue_manager.get_request_status(request_id)
                if status and status.get('status') in ['completed', 'failed']:
                    if request_id not in [r for r in submitted_ids if r in str(completed_count)]:
                        completed_count += 1
                        print(f"  ✅ Request {request_id[:8]}... {status.get('status')}")
            
            # Show queue metrics
            metrics = queue_manager.get_metrics()
            processor_status = batch_processor.get_processor_status()
            
            print(f"  📈 Queue: {metrics.get('total_in_queue', 0)} pending, "
                  f"{metrics.get('total_processing', 0)} processing, "
                  f"{metrics.get('total_completed', 0)} completed")
            print(f"  🔄 Processor: {processor_status.get('current_task_type', 'idle')} "
                  f"(cycle {processor_status.get('current_cycle_position', 0) + 1}/6)")
        
        print("\n🎉 All requests completed!")
        
        # Show final results
        print("\n📋 Final Results:")
        for i, request_id in enumerate(submitted_ids):
            status = await queue_manager.get_request_status(request_id)
            if status:
                result = status.get('result')
                if result:
                    try:
                        import json
                        result_data = json.loads(result) if isinstance(result, str) else result
                        print(f"  Request {i+1}: {result_data.get('response', 'No response')}")
                    except:
                        print(f"  Request {i+1}: {result}")
        
        # Show final metrics
        print("\n📊 Final Metrics:")
        final_metrics = queue_manager.get_metrics()
        print(f"  Total Queued: {final_metrics.get('total_queued', 0)}")
        print(f"  Total Completed: {final_metrics.get('total_completed', 0)}")
        print(f"  Total Failed: {final_metrics.get('total_failed', 0)}")
        print(f"  Success Rate: {final_metrics.get('success_rate_percent', 0):.1f}%")
        
        token_usage = final_metrics.get('token_usage', {})
        print(f"  Token Usage: {token_usage.get('current_usage', 0)}/{token_usage.get('api_allocation', 0)} "
              f"({token_usage.get('utilization_percent', 0):.1f}%)")
        
    except KeyboardInterrupt:
        print("\n⏹️  Interrupted by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        logger.exception("Error in main example")
    finally:
        # Clean up
        print("\n🧹 Cleaning up...")
        await batch_processor.stop_processing()
        print("✅ Example completed")

if __name__ == "__main__":
    asyncio.run(main())
