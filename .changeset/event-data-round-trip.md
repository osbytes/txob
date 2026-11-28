---
"txob": minor
---

Store event data as published and parse it once at delivery. `publish` used to store the schema's output and the processor parsed that again as input, so `z.date()` fields were dead-lettered on their first claim on Postgres, Redis and DynamoDB (while passing on the memory store), transforms ran twice, and transforms whose output isn't valid input never delivered. Now:

- the event keeps the data passed to `publish` (the schema's input), and handlers and `priority`/`perKey`/`defer` functions get the parsed output, with transforms applied once;
- `publish` validates the data in the form the store hands it back (new optional `TxOBStore.roundTripData`), so data a store can't keep, like a `Date` under `z.date()` in a JSON store, throws `TxOBValidationError` at publish with a hint to use `z.coerce.date()`;
- the memory store keeps event data as JSON like the Postgres, Redis and DynamoDB stores.

**Behavior change:** publishes that used to be dead-lettered at delivery now throw, and new rows in `txob_events.data` hold the input shape. Events stored by 0.6.0 deliver as before. See MIGRATING.md.
