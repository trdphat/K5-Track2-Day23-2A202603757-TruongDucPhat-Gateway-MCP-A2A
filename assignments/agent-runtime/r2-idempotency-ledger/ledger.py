"""BÀI R2 — Idempotency ledger: hoàn tiền ĐÚNG MỘT LẦN dù worker chết và retry.

Journal của R1 còn một kẽ hở: worker chết SAU khi gọi API nhưng TRƯỚC khi ghi journal
→ retry gọi API lần nữa. Idempotency key của API chỉ che được trong 24 giờ (xem
04-platform/4e-durable-runtime/idempotency_demo.py, kịch bản C).

Lời giải của nền tảng — sổ ledger bền, không hết hạn:
  1. Ghi Ý ĐỊNH (status = pending + payload) TRƯỚC khi gọi API
  2. Gọi API với idempotency key (= mã tham chiếu của mình)
  3. Ghi KẾT QUẢ (status = done)
  Retry gặp pending → ĐỐI SOÁT với API (find_by_reference) trước khi gọi lại.
  Cùng key nhưng payload khác → IdempotencyConflict (giống Stripe trả lỗi 400).

Thảo luận:
  - Commit pending trước API giữ lại ý định nếu worker chết sau khi đối tác đã
    hoàn tiền nhưng trước khi lưu kết quả; retry biết phải đối soát giao dịch.
  - Nếu không có find_by_reference, có thể dùng webhook hoặc báo cáo giao dịch
    mang mã tham chiếu để đối soát. Khi kết quả vẫn chưa rõ thì chờ xác minh,
    không tự gọi lại sau TTL; cần đối tác hỗ trợ key bền để bảo đảm không trùng.
  - Cùng key mà khác số tiền / đơn hàng là hai yêu cầu mâu thuẫn; trả kết quả cũ
    sẽ che lỗi nghiệp vụ, còn gọi lại sẽ phá tính idempotent, nên phải báo lỗi.

Tự chấm:  pytest -v
"""

from __future__ import annotations

import json
import sqlite3

HOUR = 3600


# ---- API thanh toán bên ngoài (đã viết sẵn, giống demo 4e) ----------------------------
class PaymentAPI:
    KEY_TTL = 24 * HOUR  # API chỉ nhớ idempotency key trong 24 giờ

    def __init__(self) -> None:
        self.refunds: list[dict] = []  # tiền thật đã rời khỏi công ty
        self._keys: dict[str, tuple[dict, float]] = {}

    def refund(self, order_id: str, amount: int, now: float, idempotency_key: str | None = None) -> dict:
        if idempotency_key:
            seen = self._keys.get(idempotency_key)
            if seen and now - seen[1] < self.KEY_TTL:
                return seen[0]
        record = {"id": f"re_{len(self.refunds) + 1}", "order_id": order_id, "amount": amount,
                  "reference": idempotency_key}
        self.refunds.append(record)
        if idempotency_key:
            self._keys[idempotency_key] = (record, now)
        return record

    def find_by_reference(self, reference: str) -> dict | None:
        """Tra giao dịch theo mã tham chiếu — không hết hạn (dùng để đối soát)."""
        return next((r for r in self.refunds if r["reference"] == reference), None)


class IdempotencyConflict(Exception):
    """Cùng idempotency key nhưng nội dung yêu cầu khác lần trước."""


def make_key(workflow_id: str, step: str) -> str:
    """Key TẤT ĐỊNH cho một bước của một workflow: retry phải ra đúng key cũ.
    (Đừng dùng uuid4() hay thời gian — mỗi lần retry sẽ ra key mới.)"""
    # Encode the pair without delimiter collisions (e.g. IDs containing ':').
    return json.dumps([workflow_id, step], ensure_ascii=False, separators=(",", ":"))


class Ledger:
    def __init__(self, db_path: str) -> None:
        self._db = sqlite3.connect(db_path)
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS ledger (
                key TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('pending', 'done')),
                result TEXT
            )"""
        )
        self._db.commit()

    def get(self, key: str) -> dict | None:
        """None nếu chưa có key; ngược lại {"payload": dict, "status": "pending"|"done", "result": dict|None}."""
        row = self._db.execute(
            "SELECT payload, status, result FROM ledger WHERE key = ?", (key,)
        ).fetchone()
        if row is None:
            return None
        payload, status, result = row
        return {
            "payload": json.loads(payload),
            "status": status,
            "result": json.loads(result) if result is not None else None,
        }

    def put_pending(self, key: str, payload: dict) -> None:
        """Ghi ý định: dòng mới với status 'pending'. Nhớ commit()."""
        with self._db:
            self._db.execute(
                "INSERT INTO ledger (key, payload, status) VALUES (?, ?, 'pending')",
                (key, json.dumps(payload)),
            )

    def mark_done(self, key: str, result: dict) -> None:
        """Chuyển dòng sang 'done' và lưu kết quả. Nhớ commit()."""
        with self._db:
            updated = self._db.execute(
                "UPDATE ledger SET status = 'done', result = ? WHERE key = ?",
                (json.dumps(result), key),
            )
            if updated.rowcount != 1:
                raise KeyError(key)

    def close(self) -> None:
        self._db.close()


def issue_refund_once(ledger: Ledger, api: PaymentAPI, key: str, order_id: str, amount: int,
                      now: float) -> dict:
    """Hoàn tiền đúng một lần cho `key`, kể cả khi bị gọi lại nhiều lần / sau khi worker chết.

    payload = {"order_id": order_id, "amount": amount}
      - Ledger chưa có key  → put_pending(key, payload)  →  gọi API  →  mark_done
      - Có key, payload khác → raise IdempotencyConflict
      - Có key, status done  → trả result đã lưu, KHÔNG gọi API
      - Có key, status pending (lần trước chết giữa chừng):
            api.find_by_reference(key) thấy → mark_done rồi trả về
            không thấy                     → gọi API rồi mark_done
    Luôn truyền idempotency_key=key khi gọi api.refund(...).
    """
    payload = {"order_id": order_id, "amount": amount}
    row = ledger.get(key)
    if row is None:
        ledger.put_pending(key, payload)
    else:
        if row["payload"] != payload:
            raise IdempotencyConflict(f"Key {key!r} already has a different refund payload")
        if row["status"] == "done":
            return row["result"]
        result = api.find_by_reference(key)
        if result is not None:
            ledger.mark_done(key, result)
            return result

    result = api.refund(order_id, amount, now=now, idempotency_key=key)
    ledger.mark_done(key, result)
    return result
