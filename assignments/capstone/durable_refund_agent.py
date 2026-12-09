"""BÀI TỔNG HỢP (nâng cao) — Agent hoàn tiền A2A SỐNG QUA RESTART.

Agent hoàn tiền ở 04-platform/4d-a2a/refund_agent.py có hai chỗ "mất trí nhớ" khi process chết:
  1. InMemoryTaskStore  → client gửi "approve" vào task cũ: TaskNotFoundError
  2. PENDING (dict)     → kể cả còn task, agent cũng quên đơn nào, bao nhiêu tiền đang chờ duyệt
Và issue_refund không có idempotency key → nếu bước hoàn tiền bị chạy lại, khách được hoàn hai lần.

Code nghiệp vụ giống refund_agent.py, với ba thành phần bền qua restart:
  1. open_task_store()        DatabaseTaskStore trên SQLite (sqlite+aiosqlite) thay cho InMemoryTaskStore
  2. PendingApprovals         lưu khoản chờ duyệt vào SQLite (bảng riêng, cùng file DB)
  3. _issue_refund()          gọi payments.refund(..., idempotency_key=...) với key tất định

Chạy thử:  python durable_refund_agent.py         → http://127.0.0.1:9301  (DB: refund_agent.db)
Tự chấm:   pytest -v      (test tắt agent giữa chừng rồi khởi động lại từ cùng file DB)

Thảo luận:
  - Hai replica còn cần DB dùng chung, khoá/claim hoặc kiểm soát phiên bản task,
    và phối hợp cập nhật task với khoản chờ duyệt; idempotency key vẫn cần ở API.
    SQLite trên đĩa cục bộ không tự cung cấp những bảo đảm đó giữa nhiều máy.
  - Có thể lưu order_id/amount trong metadata của task để chỉ có một bản trạng thái;
    đổi lại phải quản lý schema/version và cập nhật nguyên tử trong task store.
  - Khi dùng LangGraph, ánh xạ task_id sang thread_id ổn định, thêm tenant/user
    vào namespace và kiểm tra quyền truy cập trước khi resume cùng thread.
"""

from __future__ import annotations

import re
import sqlite3
from contextlib import asynccontextmanager

import uvicorn
from a2a.helpers import get_message_text, new_task_from_user_message, new_text_message, new_text_part
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import DatabaseTaskStore, TaskStore, TaskUpdater
from a2a.types import AgentCapabilities, AgentCard, AgentInterface, AgentSkill, TaskState
from sqlalchemy.ext.asyncio import create_async_engine
from starlette.applications import Starlette

PORT = 9301
APPROVAL_THRESHOLD = 1_000_000


def make_agent_card(base_url: str) -> AgentCard:
    return AgentCard(
        name="durable-refund-agent",
        description="Hoàn tiền; khoản lớn cần người duyệt; task sống qua restart",
        version="2.0.0",
        default_input_modes=["text/plain"],
        default_output_modes=["text/plain"],
        capabilities=AgentCapabilities(streaming=False),
        supported_interfaces=[AgentInterface(protocol_binding="JSONRPC", url=base_url, protocol_version="1.0")],
        skills=[AgentSkill(id="refund.request", name="Tạo yêu cầu hoàn tiền",
                           description="Hoàn tiền cho một đơn; khoản lớn cần người duyệt",
                           tags=["refund", "approval"], examples=["hoàn tiền LX-1024 250000"])],
    )


def open_task_store(db_path: str) -> tuple[TaskStore, object]:
    """Trả về (task_store, engine). Engine được dispose khi app tắt (xem build_app)."""
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    return DatabaseTaskStore(engine=engine, create_table=True), engine


class PendingApprovals:
    """Khoản hoàn tiền đang chờ duyệt, lưu trong SQLite: task_id → (order_id, amount)."""

    def __init__(self, db_path: str) -> None:
        # check_same_thread=False: agent chạy trong event loop, có thể khác thread tạo connection
        self._db = sqlite3.connect(db_path, check_same_thread=False)
        with self._db:
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS pending_approvals "
                "(task_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, amount INTEGER NOT NULL)"
            )

    def add(self, task_id: str, order_id: str, amount: int) -> None:
        with self._db:
            self._db.execute(
                "INSERT INTO pending_approvals(task_id, order_id, amount) VALUES (?, ?, ?) "
                "ON CONFLICT(task_id) DO UPDATE SET order_id=excluded.order_id, amount=excluded.amount",
                (task_id, order_id, amount),
            )

    def get(self, task_id: str) -> tuple[str, int] | None:
        return self._db.execute(
            "SELECT order_id, amount FROM pending_approvals WHERE task_id = ?", (task_id,)
        ).fetchone()

    def remove(self, task_id: str) -> None:
        with self._db:
            self._db.execute("DELETE FROM pending_approvals WHERE task_id = ?", (task_id,))


class DurableRefundExecutor(AgentExecutor):
    def __init__(self, pending: PendingApprovals, payments) -> None:
        self.pending = pending
        self.payments = payments  # payments.refund(order_id, amount, idempotency_key) -> {"id": ...}

    async def _issue_refund(self, updater: TaskUpdater, task_id: str, order_id: str, amount: int) -> None:
        # Retry cùng task dùng lại key để API không hoàn tiền lần thứ hai.
        key = f"{task_id}:issue_refund"
        result = self.payments.refund(order_id, amount, idempotency_key=key)
        await updater.add_artifact(parts=[new_text_part(
            text=f"Đã hoàn {amount:,}đ cho đơn {order_id} (mã giao dịch {result['id']})", media_type="text/plain")])

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        text = get_message_text(context.message).strip()
        task = context.current_task
        if task is None:
            task = new_task_from_user_message(context.message)
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue=event_queue, task_id=task.id, context_id=task.context_id)

        def reply(msg: str):
            return new_text_message(msg, context_id=task.context_id, task_id=task.id)

        waiting = self.pending.get(task.id)
        if waiting is not None:  # lượt trả lời của người duyệt — có thể đến SAU khi agent restart
            order_id, amount = waiting
            if text.lower() == "approve":
                await self._issue_refund(updater, task.id, order_id, amount)
                self.pending.remove(task.id)
                await updater.complete(message=reply("Đã được duyệt và hoàn tiền."))
            else:
                self.pending.remove(task.id)
                await updater.reject(message=reply("Người duyệt từ chối yêu cầu hoàn tiền."))
            return

        await updater.update_status(TaskState.TASK_STATE_WORKING, message=reply("Đang kiểm tra yêu cầu..."))
        m = re.search(r"(LX-\d+)\D+(\d[\d.,]*)", text)
        if not m:
            await updater.failed(message=reply("Không đọc được mã đơn và số tiền."))
            return
        order_id, amount = m.group(1), int(re.sub(r"[.,]", "", m.group(2)))
        if amount <= APPROVAL_THRESHOLD:
            await self._issue_refund(updater, task.id, order_id, amount)
            await updater.complete(message=reply("Hoàn tiền xong."))
        else:
            self.pending.add(task.id, order_id, amount)
            await updater.requires_input(
                message=reply(f"Khoản {amount:,}đ vượt ngưỡng. Cần người duyệt: gửi 'approve' hoặc 'reject'."))

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        raise NotImplementedError("Không hỗ trợ huỷ")


# ---- Phần khung, không cần sửa ---------------------------------------------------------
def build_app(base_url: str, db_path: str, payments) -> Starlette:
    card = make_agent_card(base_url)
    task_store, engine = open_task_store(db_path)
    executor = DurableRefundExecutor(PendingApprovals(db_path), payments)
    handler = DefaultRequestHandler(agent_executor=executor, task_store=task_store, agent_card=card)

    @asynccontextmanager
    async def lifespan(app):
        yield
        if engine is not None:
            await engine.dispose()

    return Starlette(routes=[*create_agent_card_routes(card), *create_jsonrpc_routes(handler, "/")],
                     lifespan=lifespan)


class DemoPayments:
    """API thanh toán giả dùng khi chạy tay: in ra và nhớ key đã thấy (trong RAM)."""

    def __init__(self) -> None:
        self.seen: dict[str, dict] = {}

    def refund(self, order_id: str, amount: int, idempotency_key: str) -> dict:
        if idempotency_key not in self.seen:
            print(f"[payments] hoàn {amount:,}đ cho {order_id}  key={idempotency_key}")
            self.seen[idempotency_key] = {"id": f"re_{len(self.seen) + 1}"}
        return self.seen[idempotency_key]


if __name__ == "__main__":
    uvicorn.run(build_app(f"http://127.0.0.1:{PORT}", "refund_agent.db", DemoPayments()),
                host="127.0.0.1", port=PORT, log_level="warning")
