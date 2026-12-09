"""BÀI R1 — Tự viết "durable execution" tối giản: ghi journal từng bước vào SQLite.

Đây là ý tưởng cốt lõi bên dưới Temporal / Restate / DBOS:
  - Mỗi lần workflow gọi run.step("tên", fn) → chạy fn, GHI KẾT QUẢ vào journal.
  - Process chết giữa chừng → chạy lại workflow TỪ ĐẦU với cùng run_id.
    Bước nào đã có trong journal → KHÔNG chạy lại fn, trả luôn kết quả đã lưu (replay).
    Bước chưa có → chạy thật.
  - Vì replay dựa vào THỨ TỰ các bước, code workflow phải tất định (deterministic):
    đổi thứ tự / tên bước giữa hai lần chạy → NonDeterminismError.
    Lấy giờ hiện tại cũng phải đi qua journal (run.now()), nếu không mỗi lần replay ra giá trị khác.

Thảo luận:
  - Thời gian, số ngẫu nhiên và dữ liệu ngoài workflow có thể thay đổi khi replay;
    ghi chúng qua step giữ nguyên kết quả và nhánh điều khiển của run cũ.
  - Đổi thứ tự bước làm lịch sử không khớp: run báo NonDeterminismError. Khi nâng
    phiên bản cần giữ đường chạy cũ hoặc dùng workflow versioning / patching.
  - Journal chưa bảo vệ cửa sổ sau khi charge_card đã trừ tiền nhưng trước khi
    kết quả được commit: retry có thể trừ lần nữa. R2 bổ sung ledger và đối soát.

Chạy thử:  python durable.py        (mô phỏng crash rồi chạy lại)
Tự chấm:   pytest -v
"""

from __future__ import annotations

import json
import sqlite3
import time
from typing import Any, Callable


class NonDeterminismError(RuntimeError):
    """Code workflow gọi các bước khác với những gì journal đã ghi."""


class DurableRun:
    def __init__(self, db_path: str, run_id: str) -> None:
        self.run_id = run_id
        self._db = sqlite3.connect(db_path)
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS journal (
                run_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                name TEXT NOT NULL,
                result TEXT NOT NULL,
                PRIMARY KEY (run_id, seq)
            )"""
        )
        self._db.commit()
        self._seq = 0  # vị trí bước tiếp theo trong lần chạy này

    def step(self, name: str, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Replay kết quả đã commit cho mỗi (run_id, vị trí bước) qua restart.

        - Journal đã có bước ở vị trí này:
            tên khớp   → trả kết quả đã lưu (json.loads), KHÔNG gọi fn
            tên khác   → raise NonDeterminismError
        - Chưa có → gọi fn; nếu fn raise thì để lỗi bay ra và KHÔNG ghi gì;
          nếu thành công → ghi kết quả (json.dumps) + commit, rồi trả về.
        - Giá trị trả về lần đầu phải GIỐNG HỆT lúc replay (gợi ý: trả json.loads(json.dumps(...))).
        """
        row = self._db.execute(
            "SELECT name, result FROM journal WHERE run_id = ? AND seq = ?",
            (self.run_id, self._seq),
        ).fetchone()
        if row is not None:
            recorded_name, serialized = row
            if recorded_name != name:
                raise NonDeterminismError(
                    f"Run {self.run_id!r}, step {self._seq}: "
                    f"expected {recorded_name!r}, got {name!r}"
                )
        else:
            # An exception leaves this position unrecorded so a retry can run it.
            serialized = json.dumps(fn(*args, **kwargs))
            with self._db:
                self._db.execute(
                    "INSERT INTO journal (run_id, seq, name, result) VALUES (?, ?, ?, ?)",
                    (self.run_id, self._seq, name, serialized),
                )
        self._seq += 1
        return json.loads(serialized)

    def now(self) -> float:
        """Thời điểm hiện tại, nhưng đi qua journal để replay ra cùng một giá trị."""
        return self.step("now", time.time)

    def history(self) -> list[tuple[int, str]]:
        """Danh sách (seq, name) đã ghi của run này, theo thứ tự seq."""
        return self._db.execute(
            "SELECT seq, name FROM journal WHERE run_id = ? ORDER BY seq",
            (self.run_id,),
        ).fetchall()

    def close(self) -> None:
        self._db.close()


# ---- Workflow mẫu (đã viết sẵn) — test dùng đúng hàm này -----------------------------
def order_workflow(run: DurableRun, order_id: str, services) -> dict:
    """Đặt hàng: giữ hàng → trừ tiền → tạo vận đơn. Mỗi bước là một side effect ra ngoài."""
    placed_at = run.now()
    reservation = run.step("reserve_stock", services.reserve_stock, order_id)
    payment = run.step("charge_card", services.charge_card, order_id)
    shipment = run.step("create_shipment", services.create_shipment, order_id)
    return {"order_id": order_id, "placed_at": placed_at, "reservation": reservation,
            "payment": payment, "shipment": shipment}


if __name__ == "__main__":
    import os
    import tempfile

    class Services:
        def __init__(self, crash_on: str | None = None) -> None:
            self.crash_on = crash_on

        def _do(self, what: str, order_id: str) -> str:
            print(f"    [side effect] {what} cho {order_id}")
            if what == self.crash_on:
                raise RuntimeError(f"worker chết trong lúc {what}")
            return f"{what}-ok"

        def reserve_stock(self, order_id):
            return self._do("reserve_stock", order_id)

        def charge_card(self, order_id):
            return self._do("charge_card", order_id)

        def create_shipment(self, order_id):
            return self._do("create_shipment", order_id)

    db = os.path.join(tempfile.mkdtemp(), "runs.db")
    print("Lần chạy 1 — worker chết ở bước create_shipment:")
    try:
        order_workflow(DurableRun(db, "order-LX-2048"), "LX-2048", Services(crash_on="create_shipment"))
    except RuntimeError as e:
        print(f"    !! {e}")
    print("Lần chạy 2 — process mới, cùng run_id:")
    print("   ", order_workflow(DurableRun(db, "order-LX-2048"), "LX-2048", Services()))
