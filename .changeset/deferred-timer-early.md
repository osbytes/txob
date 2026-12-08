---
"txob": patch
---

Fix deferred and backed-off deliveries occasionally waiting a full polling interval: when the due-time timer fired a moment before the delivery's `run_after`, the poll found nothing due. The timer now re-arms until the delivery is due.
