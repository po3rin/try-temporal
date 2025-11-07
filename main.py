import asyncio
from datetime import timedelta
from temporalio.client import Client
from temporalio.worker import Worker
from temporalio import workflow, activity


# ============================================================================
# Activity（アクティビティ）の定義
# ============================================================================
# Activityとは、実際のビジネスロジック（処理）を実行する関数です。
# 例：データベースへの書き込み、外部APIの呼び出し、ファイルの処理など
#
# Activityの特徴：
# - 実際の処理を行う（副作用がある処理）
# - 失敗した場合、自動的にリトライされる
# - Workflowから呼び出される
# - 非同期（async）関数である必要がある
#
# @activity.defn デコレータを付けることで、TemporalがActivityとして認識します
@activity.defn
async def say_hello(name: str) -> str:
    """
    挨拶メッセージを返すActivity関数
    
    Args:
        name: 挨拶する相手の名前
        
    Returns:
        挨拶メッセージ文字列
    """
    return f"Hello, {name}!"


@activity.defn
async def say_goodbye(name: str) -> str:
    """
    別れのメッセージを返すActivity関数
    
    複数のActivityを順番に実行する例として追加しました。
    
    Args:
        name: 別れを告げる相手の名前
        
    Returns:
        別れのメッセージ文字列
    """
    return f"Goodbye, {name}!"


@activity.defn
async def format_name(name: str) -> str:
    """
    名前をフォーマットするActivity関数
    
    他のActivityの結果を別のActivityの入力として使う例として追加しました。
    このActivityは、名前を大文字に変換して、敬称を付けます。
    
    Args:
        name: フォーマットする名前
        
    Returns:
        フォーマットされた名前（大文字 + 敬称）
    """
    # 名前を大文字に変換して、敬称を付ける
    return f"Mr./Ms. {name.upper()}"


@activity.defn
async def create_greeting(formatted_name: str) -> str:
    """
    フォーマットされた名前を使って挨拶メッセージを作成するActivity関数
    
    他のActivityの結果（formatted_name）を入力として受け取る例です。
    
    Args:
        formatted_name: フォーマットされた名前（他のActivityの結果）
        
    Returns:
        挨拶メッセージ文字列
    """
    return f"Welcome, {formatted_name}! We are glad to have you here."


# ============================================================================
# Workflow（ワークフロー）の定義
# ============================================================================
# Workflowとは、複数のActivityを順番に実行したり、条件分岐したりする
# ビジネスプロセス全体の流れを定義するクラスです。
#
# Workflowの特徴：
# - 処理の流れ（オーケストレーション）を定義する
# - 決定論的（同じ入力に対して常に同じ結果）である必要がある
# - Activityを呼び出すが、直接的な処理（DB書き込みなど）は行わない
# - 失敗しても状態が保持され、再実行できる
#
# @workflow.defn デコレータを付けることで、TemporalがWorkflowとして認識します
@workflow.defn
class HelloWorkflow:
    """
    挨拶を行うWorkflowクラス
    
    このWorkflowは、複数のActivityを順番に実行してメッセージを生成します。
    
    例1: 同じ入力を使って複数のActivityを実行
    - say_hello と say_goodbye の両方に同じ name を渡す
    
    例2: 他のActivityの結果を別のActivityの入力として使う
    - format_name の結果（formatted_name）を create_greeting の入力として使う
    - これにより、Activity間でデータを連鎖的に処理できます
    """
    
    # @workflow.run デコレータを付けたメソッドが、Workflowのエントリーポイントになります
    @workflow.run
    async def run(self, name: str) -> str:
        """
        Workflowの実行メソッド
        
        Args:
            name: 挨拶する相手の名前
            
        Returns:
            Activityから返されたメッセージ（複数のActivityの結果を結合）
        """
        # ========================================================================
        # 例1: 複数のActivityを順番に実行する（同じ入力を使う）
        # ========================================================================
        # 1. 最初のActivityを実行
        hello_message = await workflow.execute_activity(
            say_hello,  # 実行するActivity関数
            name,       # Activity関数に渡す引数
            start_to_close_timeout=timedelta(seconds=60),  # タイムアウト設定
        )
        
        # 2. 2つ目のActivityを実行（同じ入力を使う）
        goodbye_message = await workflow.execute_activity(
            say_goodbye,  # 実行するActivity関数
            name,         # Activity関数に渡す引数（同じnameを使う）
            start_to_close_timeout=timedelta(seconds=60),  # タイムアウト設定
        )
        
        # ========================================================================
        # 例2: 他のActivityの結果を別のActivityの入力として使う
        # ========================================================================
        # 1. 最初のActivityを実行して、結果を取得
        formatted_name = await workflow.execute_activity(
            format_name,  # 名前をフォーマットするActivity
            name,         # 元の名前を渡す
            start_to_close_timeout=timedelta(seconds=60),
        )
        # formatted_name には "Mr./Ms. WORLD" のような値が入ります
        
        # 2. 1つ目のActivityの結果（formatted_name）を2つ目のActivityの入力として使う
        greeting_message = await workflow.execute_activity(
            create_greeting,  # 挨拶メッセージを作成するActivity
            formatted_name,   # 1つ目のActivityの結果を入力として渡す
            start_to_close_timeout=timedelta(seconds=60),
        )
        # greeting_message には "Welcome, Mr./Ms. WORLD! We are glad to have you here." が入ります
        
        # 3. すべての結果を結合して返す
        return f"{hello_message} {goodbye_message}\n{greeting_message}"
        
        # 注意：複数のActivityを並列実行したい場合は、asyncio.gather()を使うこともできます
        # 例：
        # hello_task = workflow.execute_activity(say_hello, name, ...)
        # goodbye_task = workflow.execute_activity(say_goodbye, name, ...)
        # hello_message, goodbye_message = await asyncio.gather(hello_task, goodbye_task)


# ============================================================================
# Worker（ワーカー）の起動
# ============================================================================
# Workerとは、Temporalサーバーからタスクを受け取って実行するプロセスです。
# Workerは以下の役割を持ちます：
# - Temporalサーバーに接続する
# - タスクキューからタスクを受け取る
# - WorkflowやActivityを実行する
# - 実行結果をTemporalサーバーに返す
async def main():
    # Temporalサーバーに接続
    # localhost:7233 はローカルのTemporalサーバーのデフォルトポートです
    client = await Client.connect("localhost:7233")
    
    # Workerを作成
    # Workerは、どのWorkflowとActivityを実行できるかを登録する必要があります
    worker = Worker(
        client,  # Temporalクライアント
        task_queue="hello-task-queue",  # タスクキュー名（複数のWorkerで共有する名前）
        workflows=[HelloWorkflow],  # このWorkerが実行できるWorkflowのリスト
        # activities=[say_hello] について：
        # - このWorkerが実行できるActivity関数のリスト
        # - Workflowから呼び出されたActivityは、このWorkerで実行されます
        # - 複数のActivityを登録する場合は [say_hello, say_goodbye, ...] のようにリストに追加
        # - この例では、say_hello と say_goodbye の2つのActivityを登録しています
        #
        # activities=[] の場合（空のリスト）：
        # - Workflow自体は実行できます（WorkflowはActivityを呼び出さない場合）
        # - しかし、Workflow内でActivityを呼び出そうとすると、そのActivityを実行できるWorkerが
        #   見つからないため、エラーになります
        # - 例：Activityを呼び出さないWorkflow（単純な計算だけを行う）の場合は activities=[] でも動作します
        # - 例：このコードのようにWorkflow内でActivityを呼び出す場合は、すべてのActivityを登録する必要があります
        # - この例では、say_hello, say_goodbye, format_name, create_greeting の4つのActivityを登録しています
        activities=[
            say_hello,        # 挨拶Activity
            say_goodbye,     # 別れActivity
            format_name,     # 名前フォーマットActivity
            create_greeting, # 挨拶メッセージ作成Activity（他のActivityの結果を使う）
        ],  # このWorkerが実行できるActivityのリスト（複数登録可能）
    )
    
    print("Worker starting...")
    print("Worker is waiting for tasks. Press Ctrl+C to stop.")
    # Workerを起動
    # - このメソッドは継続的に実行され、タスクキューからタスクを受け取るのを待機します
    # - タスクが来ると、登録されたWorkflowやActivityを実行します
    # - Ctrl+Cで停止できます
    await worker.run()


if __name__ == "__main__":
    # 非同期関数を実行
    asyncio.run(main())
