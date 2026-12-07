# TN writes

`TNConnector.write_all` publishes an oracle tip. By default the on-chain `date` is the broadcast time, not the observation day. The observation day is stored beside the writer in a watermark file.

## What gets sent

The frame's newest `date` / `value` row is the tip. Pass `broadcast_history=True` to insert the full dated series instead. Those dates are left as they are.

Pass `stamp_observation_date=True` to stamp the tip at its observation day (00:00 UTC) instead of the broadcast time, in live and stage mode. Use it for a stream whose history sits on observation dates, such as CPI and PCE at the start of each data month: year-over-year markets compare a print with the one a year earlier, so new prints must use the same dates (truflation/website#5255). A new value for the same observation day overwrites that record.

An empty frame is not buffered. A tip that matches the watermark is not buffered. A batch file or insert therefore contains only the streams that had something new on that call. A later call that omits a stream does not erase that stream from an earlier pending file.

| Incoming tip vs watermark             | Action  |
| ------------------------------------- | ------- |
| No watermark yet                      | Publish |
| Newer observation day, any value      | Publish |
| Same or older observation day, any value | Skip |

Same-day value changes (manual recomputes, source fixes) stay in MariaDB / the API; they do not mint a second TN tip for that observation day.

The watermark is written after the insert succeeds. It is also written when every transaction was broadcast but confirmation timed out, so a retry does not mint a second on-chain date for that tip.

Default path: `{TN_STAGE_DIR}/watermarks/{stream_id}.json`. `TN_STAGE_DIR` defaults to `trufnetwork`. `TN_WATERMARK_DIR` replaces the directory.

`if_exists` defaults to `append`. `replace` drops and recreates a stream only when that stream is actually buffered. An unchanged tip skips before the drop.

## Stage, then drain

`TN_WRITE_MODE` defaults to `live` (insert during the calc). `stage` writes `pending/*.json` and does not move the watermark. The pending record stores the value and observation day. `event_time` is stamped when a drain broadcasts it, then kept on that file so a retry uses the same timestamp. A tip written with `stamp_observation_date=True` already has its date, and the drain leaves it as it is.

Each staged stream records its `table`. `TNConnector.drain_pending(select)` sends the streams for which `select(batch_key, table)` returns true. The caller owns the publish schedule (transformers: `api_schedule.should_broadcast`). When a file mixes selected and rejected streams, the rejected ones are split into `pending/*_held.json` with the same `created_at`, and the rest of the file is sent.

The drain keeps the newest staged tip per stream. An older copy that shares a file with some other stream is not inserted. Older files stay in `pending/` until that insert finishes, then move to `done/`. A tip already stored in the watermark is not sent again. A file that is not valid JSON is logged and moved to `failed/`.

`if_exists=replace` applies only to the streams that were staged with `replace`.

Directories under `TN_STAGE_DIR`: `pending/`, `processing/`, `done/`, `failed/`, `watermarks/`. A crashed drain leaves files in `processing/`; the next drain moves them back to `pending/`.

## Streams on another wallet

Writes are signed with `TN_PRIVATE_KEY`, whose wallet owns every `com_truflation` stream, except the streams in `MOVED_STREAMS`. The 8 featured Predict streams moved off the stolen key to `0xdf86031577553d0ccf07151181aba8ea2453dd6b` with the same stream IDs (truflation/website#5187).

- `parse_stream_id` returns the new wallet for those streams, so reads, links and checks follow it.
- `insert_batches` groups streams by wallet and signs the moved ones with `TN_PRIVATE_KEY_PREDICT` (`PROVIDER_KEY_ENVS`). Files staged before the move are sent to the new wallet too.
- A missing, malformed or mismatched `TN_PRIVATE_KEY_PREDICT` fails only those streams. They are never signed with `TN_PRIVATE_KEY`, and the rest of the batch is still sent.

To move more streams, add their IDs to `MOVED_STREAMS`.

A transaction that is included but fails on chain (for example, the wallet has no TRUF) is still reported as sent, and its watermark is saved. `BulkInserter` only waits for inclusion, not the result code. Keep each signing wallet funded; otherwise its streams go stale with no error, and the missed tips are not resent.
