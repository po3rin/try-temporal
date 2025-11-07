import asyncio
import uuid
from temporalio.client import Client
from main import HelloWorkflow


async def main():
    # Temporalクライアントに接続
    client = await Client.connect("localhost:7233")
    
    # Workflowを実行（毎回異なるIDを生成）
    result = await client.execute_workflow(
        HelloWorkflow.run,
        "World",
        id=f"hello-workflow-{uuid.uuid4()}",
        task_queue="hello-task-queue",
    )
    
    print(f"Workflow result: {result}")


if __name__ == "__main__":
    asyncio.run(main())
