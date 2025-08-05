"""
FastAPI integration example for LLM Queue Task Manager.

This example shows how to integrate the queue system with FastAPI
for building a production-ready LLM API service.
"""

from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Optional, Dict, Any
import asyncio
import logging
import uvicorn

from llm_queue_manager import (
    RedisQueueManager,
    RedisBatchProcessor,
    QueuedRequest,
    BaseRequestProcessor
)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Request/Response models
class LLMRequest(BaseModel):
    prompt: str = Field(..., description="The prompt to process")
    model: str = Field(default="gpt-3.5-turbo", description="Model to use")
    max_tokens: int = Field(default=1000, ge=1, le=4000, description="Maximum tokens to generate")
    temperature: float = Field(default=0.7, ge=0.0, le=2.0, description="Temperature for generation")
    priority: Optional[str] = Field(default=None, description="Override priority (low/medium/long)")

class QueueResponse(BaseModel):
    request_id: str
    status: str
    task_type: str
    message: str
    estimated_tokens: int

class StatusResponse(BaseModel):
    request_id: str
    status: str
    created_at: float
    age_seconds: float
    task_type: str
    estimated_tokens: int
    retry_count: int
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    processing_time_seconds: Optional[float] = None

# Mock LLM Processor for demonstration
class MockLLMProcessor(BaseRequestProcessor):
    """Mock LLM processor that simulates API calls."""
    
    def get_required_fields(self):
        return ['prompt']
    
    async def process_request(self, request_data):
        """Simulate LLM processing."""
        prompt = request_data.get('prompt', '')
        model = request_data.get('model', 'gpt-3.5-turbo')
        max_tokens = request_data.get('max_tokens', 1000)
        temperature = request_data.get('temperature', 0.7)
        
        # Simulate processing time based on prompt length
        processing_time = min(len(prompt) / 100, 5)  # Max 5 seconds
        await asyncio.sleep(processing_time)
        
        # Generate mock response
        response_length = min(max_tokens, len(prompt) * 2)
        mock_response = f"Mock response for: {prompt[:50]}..." if len(prompt) > 50 else f"Mock response for: {prompt}"
        
        return {
            'status': 'completed',
            'model': model,
            'prompt': prompt[:100] + "..." if len(prompt) > 100 else prompt,
            'response': mock_response,
            'usage': {
                'prompt_tokens': len(prompt) // 4,
                'completion_tokens': response_length // 4,
                'total_tokens': (len(prompt) + response_length) // 4
            },
            'parameters': {
                'max_tokens': max_tokens,
                'temperature': temperature
            },
            'processing_time': processing_time
        }
    
    async def estimate_tokens(self, request_data):
        """Estimate tokens for the request."""
        prompt = request_data.get('prompt', '')
        max_tokens = request_data.get('max_tokens', 1000)
        
        # Simple estimation: input tokens + max output tokens
        input_tokens = len(prompt) // 4
        total_tokens = input_tokens + max_tokens
        
        return max(total_tokens, 100)

# Initialize queue system
processor = MockLLMProcessor()
queue_manager = RedisQueueManager()
batch_processor = RedisBatchProcessor(processor, queue_manager)

# FastAPI app
app = FastAPI(
    title="LLM Queue API",
    description="Production-ready LLM API with intelligent queue management",
    version="1.0.0"
)

@app.on_event("startup")
async def startup_event():
    """Start the batch processor on startup."""
    logger.info("Starting LLM Queue API...")
    await batch_processor.start_processing()
    logger.info("Batch processor started")

@app.on_event("shutdown")
async def shutdown_event():
    """Stop the batch processor on shutdown."""
    logger.info("Shutting down LLM Queue API...")
    await batch_processor.stop_processing()
    logger.info("Batch processor stopped")

@app.post("/v1/completions", response_model=QueueResponse)
async def create_completion(request: LLMRequest):
    """
    Submit a completion request to the queue.
    
    The request will be processed asynchronously based on its priority level.
    Use the returned request_id to check status and retrieve results.
    """
    try:
        # Prepare request data
        request_data = {
            'prompt': request.prompt,
            'model': request.model,
            'max_tokens': request.max_tokens,
            'temperature': request.temperature
        }
        
        # Estimate tokens
        estimated_tokens = await processor.estimate_tokens(request_data)
        
        # Create queued request with optional priority override
        task_type = None
        if request.priority:
            from llm_queue_manager import TaskType
            try:
                task_type = TaskType(request.priority.lower())
            except ValueError:
                raise HTTPException(status_code=400, detail=f"Invalid priority: {request.priority}")
        
        queued_request = QueuedRequest.create(
            request_data=request_data,
            estimated_tokens=estimated_tokens,
            task_type=task_type
        )
        
        # Submit to queue
        request_id = await queue_manager.add_request(queued_request)
        
        return QueueResponse(
            request_id=request_id,
            status="queued",
            task_type=queued_request.task_type.value,
            message=f"Request queued for {queued_request.task_type.value} priority processing",
            estimated_tokens=estimated_tokens
        )
        
    except Exception as e:
        logger.error(f"Error submitting completion request: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/v1/completions/{request_id}", response_model=StatusResponse)
async def get_completion_status(request_id: str):
    """
    Get the status and result of a completion request.
    
    Returns the current status, processing information, and result if completed.
    """
    try:
        status_data = await queue_manager.get_request_status(request_id)
        
        if not status_data:
            raise HTTPException(status_code=404, detail="Request not found")
        
        # Parse result if available
        result = None
        if status_data.get('result'):
            try:
                import json
                result = json.loads(status_data['result']) if isinstance(status_data['result'], str) else status_data['result']
            except (json.JSONDecodeError, TypeError):
                result = {'raw_result': status_data['result']}
        
        return StatusResponse(
            request_id=request_id,
            status=status_data['status'],
            created_at=float(status_data.get('created_at', 0)),
            age_seconds=status_data.get('age_seconds', 0),
            task_type=status_data.get('task_type', 'unknown'),
            estimated_tokens=int(status_data.get('estimated_tokens', 0)),
            retry_count=int(status_data.get('retry_count', 0)),
            result=result,
            error=status_data.get('error'),
            processing_time_seconds=status_data.get('processing_time_seconds')
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting completion status: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/v1/completions/{request_id}")
async def cancel_completion(request_id: str):
    """
    Cancel a queued completion request.
    
    Only requests that are still queued can be cancelled.
    """
    try:
        cancelled = await queue_manager.cancel_request(request_id)
        
        if not cancelled:
            raise HTTPException(
                status_code=400,
                detail="Cannot cancel request - may be processing, completed, or not found"
            )
        
        return {"message": "Request cancelled successfully", "request_id": request_id}
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error cancelling completion: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/v1/queue/metrics")
async def get_queue_metrics():
    """
    Get comprehensive queue metrics and system status.
    
    Provides information about queue lengths, processing rates, token usage, and system health.
    """
    try:
        metrics = queue_manager.get_metrics()
        processor_status = batch_processor.get_processor_status()
        
        return {
            "queue_metrics": metrics,
            "processor_status": processor_status,
            "timestamp": __import__('time').time()
        }
        
    except Exception as e:
        logger.error(f"Error getting queue metrics: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/v1/queue/health")
async def health_check():
    """
    Health check endpoint for monitoring and load balancers.
    
    Returns system health status and key metrics.
    """
    try:
        # Test Redis connection
        from llm_queue_manager.config import test_redis_connection
        redis_healthy = test_redis_connection()
        
        if not redis_healthy:
            raise HTTPException(status_code=503, detail="Redis connection failed")
        
        # Get system metrics
        metrics = queue_manager.get_metrics()
        processor_status = batch_processor.get_processor_status()
        
        # Determine health status
        token_util = metrics.get('token_usage', {}).get('utilization_percent', 0)
        queue_size = metrics.get('total_in_queue', 0)
        is_processing = processor_status.get('is_processing', False)
        
        health_status = "healthy"
        if not is_processing:
            health_status = "degraded"
        elif token_util > 95 or queue_size > 500:
            health_status = "warning"
        
        return {
            "status": health_status,
            "redis_connected": redis_healthy,
            "processor_running": is_processing,
            "queue_size": queue_size,
            "token_utilization_percent": token_util,
            "success_rate_percent": metrics.get('success_rate_percent', 0),
            "timestamp": __import__('time').time()
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        raise HTTPException(status_code=503, detail=str(e))

@app.get("/v1/models")
async def list_models():
    """
    List available models.
    
    Returns information about supported models and their capabilities.
    """
    return {
        "models": [
            {
                "id": "gpt-3.5-turbo",
                "name": "GPT-3.5 Turbo",
                "description": "Fast and efficient model for most tasks",
                "max_tokens": 4000,
                "cost_tier": "low"
            },
            {
                "id": "gpt-4",
                "name": "GPT-4",
                "description": "Most capable model for complex tasks",
                "max_tokens": 8000,
                "cost_tier": "high"
            },
            {
                "id": "mock-model",
                "name": "Mock Model",
                "description": "Mock model for testing and development",
                "max_tokens": 4000,
                "cost_tier": "free"
            }
        ]
    }

# Error handlers
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler."""
    logger.error(f"Unhandled exception: {exc}", exc_info=True)
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error", "type": "internal_error"}
    )

if __name__ == "__main__":
    uvicorn.run(
        "fastapi_integration:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
