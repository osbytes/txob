---
"txob": minor
---

Fix three ways one bad delivery could stall processing, and make the documented `defer` opt-out real:

- **Deleted events:** a pending delivery whose event was deleted (e.g. by a retention job; only Postgres cascades) crashed every MongoDB processor through an unhandled rejection, wedged the whole Redis claim batch with climbing attempts, and was claimed again forever on DynamoDB. These stores now mark such deliveries dead with `last_error` "event '...' not found", and the processor marks dead any delivery a store returns without its event and no longer lets an unexpected error escape as an unhandled rejection.
- **`perKey` keys:** a key function returning `undefined`, which its type allows, blocked every handler of the event forever. `undefined` now means no key, like `null`.
- **Fan-out errors:** a `priority`, `perKey` key or `defer` function that throws or returns an invalid value still keeps the event unfanned, but only for the failing handler's `retry.maxAttempts` fan-out attempts; then its delivery is created dead with the error and the event's other handlers run. `TxOBNewDelivery` gains an optional `error` that stores must honor (custom stores: see MIGRATING.md).
- **`defer` functions** are now called for events published with `defer` and can override it, as the docs said; returning `null`/`undefined` keeps the publisher's `defer_until`. **Behavior change:** a `defer` function that returns a value for such events used to be ignored and now wins. Static `defer` values are still overridden by `publish`.
