# webhook-relay
Reliable webhook ingestion, signature verification, and retry delivery service.

## Request size

Call `verify_webhook(body, headers, secret, max_body_bytes=1048576)` before
parsing JSON to accept at most 1 MiB of raw bytes. Larger bodies return
`False` before hashing. The default `None` preserves unlimited verification.
Set a matching limit on the HTTP server to bound memory while reading the body.

## Delivery attempt history

Enable recording on the single worker with
`queue = DeliveryQueue("events.db", send, record_history=True)`.
Call `queue.attempt_history(event_id)` for a list of dictionaries in send
order, including retries and replays. An unknown event returns an empty list.

Each row contains the UTC start time (`timestamp`), elapsed milliseconds
(`latency_ms`), `status_code` and `error` (None on success). A sender can
return an HTTP status on success or raise
`DeliveryError("service unavailable", status_code=503)` on failure.
Only raising DeliveryError triggers a retry. Existing senders that supply
no status get None for that field. Use sanitized error messages.

Recording defaults to off. History persists in SQLite after successful
replay and has no automatic expiry. Plan database retention accordingly.
History does not copy target URLs, payloads or metadata.
