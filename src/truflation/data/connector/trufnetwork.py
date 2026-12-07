from datetime import datetime, timezone
from logging import Logger
import json
import math
import os
from pathlib import Path
import queue
import threading
import traceback
import time
import concurrent.futures
from typing import List
import pandas as pd
from dotenv import load_dotenv

from .base import Connector
from .tn_stage import (
    freeze_event_time,
    group_send_batches,
    plan_drain,
    read_actionable,
    recover_processing,
    relocate,
    split_held,
    stage_batches,
    StreamSelector,
    tn_root,
    tn_write_mode,
    unpublished_streams,
    write_payload,
)

from trufnetwork_sdk_py import TNClient, STREAM_TYPE_PRIMITIVE, StreamDefinitionInput, RecordBatch, StreamLocatorInput, BulkInserter, BulkInsertError
from trufnetwork_sdk_py.utils import generate_stream_id


load_dotenv()

TN_PRIVATE_KEY = os.environ.get('TN_PRIVATE_KEY')
TN_ENDPOINT = os.environ.get('TN_ENDPOINT')

MAX_RETRIES = 3
RETRY_DELAY = 30  # seconds
QUERY_DELAY = 10  # seconds
TX_TIMEOUT = 120  # seconds to wait for a transaction before giving up

# BulkInserter.insert_all() has no total-duration bound by design — a large
# ingest can legitimately run tens of minutes. What must never happen is
# *silent* stalling (e.g. a nonce-retry loop that never resolves), so we
# watch for inactivity instead of capping wall-clock time.
BULK_INSERT_IDLE_TIMEOUT = 900  # seconds of silence (no progress/retry log line) before treating the call as stuck
BULK_INSERT_POLL_INTERVAL = 30  # seconds between liveness checks while insert_all runs

PROVIDERS_MAP = {
    'com_truflation': '0x4710a8d8f0d845da110086812a32de6d90d7ff5c',
    'com_coingecko': '0x7f573e177ee7ec50eb5dee59478285054e4e74e7',
    'com_fmp': '0xf3c816dc0576ec011e5d28367d7fa8c17bb8c6b7',
    'com_zeroxtech': '0x6d86aa58292112d6da5c78eca1cb4989a853a6fa'
}

# Streams moved off the stolen com_truflation key to a new wallet, with the
# same stream IDs: the featured Predict streams (truflation/website#5187) and
# the EPS consensus streams (#5193).
PREDICT_PROVIDER = '0xdf86031577553d0ccf07151181aba8ea2453dd6b'
FEATURED_STREAMS = (
    'st1e321de22ece39a258bc2588dd2871',  # us_latest_frozen_yoy_rate
    'st2f4cdf995b7916a3134080c099af53',  # uk_latest_frozen_yoy_rate
    'st69e3ea7f417ffa460fb7f83d9ed44d',  # ar_latest_frozen_yoy_rate
    'st1d6d41423cd9746a81ea6063b1345e',  # PCE inflation index
    'st8f1e62d3a130572ec468dda082f889',  # gov_bls_cpi
    'ste03c2844c591a10d8a524d14d23066',  # us_pce_index
    'stf6584cf470744723c90130130cb7db',  # eggs_us_index
    'st908370bca6840a648f48e7346f7c61',  # us_gasoline_index
)
# Every truf_eps_ stream goes to the new wallet, including companies added
# later (MOVED_PREFIXES). The IDs below also cover files staged before the
# move, which carry only the hashed ID.
EPS_STREAMS = (
    'st06238eb10b693a7bfa16d73511ddbe',  # truf_eps_7974.t_gaap
    'stc7b317cc0a5c4442b53297bf1ae316',  # truf_eps_abnb_gaap
    'st246fb632eb0222315ff8d1f6413904',  # truf_eps_afrm_gaap
    'stced16425331d41c3bbe830e32d8208',  # truf_eps_amd_nongaap
    'stf5ca22483fde14fca3e66fe11a7b5a',  # truf_eps_arm_nongaap
    'stf389ca288ea32310d279f6b8f66f56',  # truf_eps_cost_gaap
    'st3b20cbb4cacb461ac53a873ca2f245',  # truf_eps_dash_gaap
    'st980dcc2aa747e20505d7975706ce9d',  # truf_eps_dis_nongaap
    'stbaf822bf0824b8cf303d4b8299d267',  # truf_eps_duol_gaap
    'st906b33483913563eb550ff7278e986',  # truf_eps_elf_nongaap
    'stc8f7e96fdb6ab7001e4917bd1a8bf5',  # truf_eps_hims_gaap
    'ste38be285ffb9d2167199febed02b8d',  # truf_eps_mrna_gaap
    'stcfc1ee47859e1ce657ba2a3e4a4225',  # truf_eps_nvda_nongaap
    'stf6bc6176620a72a4933b2f4b0f88b0',  # truf_eps_orcl_nongaap
    'stb94cbe1defa7f44dfbdafed4567c76',  # truf_eps_pfe_nongaap
    'sta76f27aa64645107db2972845a93f6',  # truf_eps_pltr_nongaap
    'stfee4a059212ce5a1d0e57d3972682f',  # truf_eps_tem_nongaap
    'st63e16a3ec6169aa8c01469d2b8d4c5',  # truf_eps_vrtx_nongaap
    'st1701447bdbd48ee8027b5b5acc8c8e',  # truf_eps_wmt_nongaap
    'stdad62e6bdad57cd4b8962276fed700',  # truf_eps_xyz_nongaap
)
MOVED_STREAMS = {
    PROVIDERS_MAP['com_truflation']: {
        stream_id: PREDICT_PROVIDER for stream_id in FEATURED_STREAMS + EPS_STREAMS
    },
}
# Raw stream names (prefix stripped, before hashing) that moved by prefix.
MOVED_PREFIXES = {
    PROVIDERS_MAP['com_truflation']: {'truf_eps_': PREDICT_PROVIDER},
}
# Env var with the signing key of each provider that is not TN_PRIVATE_KEY's.
PROVIDER_KEY_ENVS = {PREDICT_PROVIDER: 'TN_PRIVATE_KEY_PREDICT'}


def stream_provider(stream_id: str, provider: str, raw_stream_id: str | None = None) -> str:
    """Return the wallet that owns ``stream_id`` now that some streams moved.

    ``raw_stream_id`` is the name before hashing, when known, so streams moved
    by prefix resolve too.
    """
    moved = MOVED_STREAMS.get(provider.lower(), {}).get(stream_id)
    if moved:
        return moved
    if raw_stream_id:
        for prefix, new_provider in MOVED_PREFIXES.get(provider.lower(), {}).items():
            if raw_stream_id.startswith(prefix):
                return new_provider
    return provider


class MissingSignerKey(RuntimeError):
    pass


def parse_stream_id(stream_id, providers_map):
    if stream_id.endswith('_yoy'):
        method = 'getIndexChange'
        stream_id = stream_id[:-4]
    elif stream_id.endswith('_divergence'):
        method = 'get_divergence_index_change'
        stream_id = stream_id[:-11]
    else:
        method = 'getRecords'


    for prefix, provider in providers_map.items():
        prefix_with_sep = prefix + '_'
        if stream_id.startswith(prefix_with_sep):
            formatted_stream_id = stream_id[len(prefix_with_sep):]
            provider = stream_provider(generate_stream_id(formatted_stream_id), provider, formatted_stream_id)
            return formatted_stream_id, method, provider
    
    # If no known prefix is found
    raise ValueError(f"Unknown streamId prefix for '{stream_id}'")

# Convert date strings to Unix timestamps
def date_to_unix(date_str, format="%Y-%m-%d"):
    if not date_str:
        return None

    dt = datetime.strptime(date_str, format).replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def _split_revision_slots(records: list[dict]) -> list[list[dict]]:
    """Group records into slots where each slot has at most one row per date.
    Slot 0 = first occurrence of each date, slot 1 = second, etc.
    Each slot after 0 must be inserted in a separate tx so revisions land at different block heights."""
    pending = list(records)
    slots: list[list[dict]] = []
    while pending:
        seen_dates: set = set()
        slot: list[dict] = []
        leftover: list[dict] = []
        for r in pending:
            if r['date'] in seen_dates:
                leftover.append(r)
            else:
                seen_dates.add(r['date'])
                slot.append(r)
        slots.append(slot)
        pending = leftover
    return slots


def _oracle_tip_records(data: pd.DataFrame, event_time: int | None = None) -> list[dict]:
    """Keep only the newest observation and stamp event_time as publish time.

    TN is used as an oracle tip, not a backfilled observation-day series: when
    the source DB gains a newly computed value, broadcast that tip with now().
    Pass broadcast_history=True to write_all to restore full-history inserts,
    or stamp_observation_date=True to stamp the tip at its observation date
    (_observation_tip_records).
    """
    if data.empty:
        return []
    if 'date' not in data.columns or 'value' not in data.columns:
        raise ValueError("TN write requires 'date' and 'value' columns")
    tip = data.sort_values('date').tail(1)
    ts = event_time if event_time is not None else int(datetime.now(timezone.utc).timestamp())
    return [{'date': ts, 'value': tip['value'].iloc[0]}]


def _observation_tip_records(obs_date: str, tip_value) -> list[dict]:
    """The tip stamped at its observation date (00:00 UTC), not at publish time.

    For streams whose history sits on observation dates, such as monthly
    indexes stamped at the start of their data month: a year-over-year read
    compares a print with the record a year earlier, so new prints must use the
    same convention.
    """
    ts = int(pd.Timestamp(obs_date, tz='UTC').timestamp())
    return [{'date': ts, 'value': float(tip_value) if _is_number(tip_value) else tip_value}]


def _values_equal(a, b, rel_tol: float = 1e-9, abs_tol: float = 1e-9) -> bool:
    try:
        return math.isclose(float(a), float(b), rel_tol=rel_tol, abs_tol=abs_tol)
    except (TypeError, ValueError):
        return a == b


def _save_batch_watermarks(batches: list) -> None:
    published_at = datetime.now(timezone.utc).isoformat()
    seen: set[str] = set()
    for batch in reversed(batches):
        sid = batch.get('stream_id')
        obs = batch.get('observation_date')
        if not sid or not obs or sid in seen:
            continue
        seen.add(sid)
        value = batch['inputs'][-1]['value'] if batch.get('inputs') else None
        save_tn_watermark(sid, obs, value, published_at)


def _watermark_dir() -> Path:
    override = os.environ.get('TN_WATERMARK_DIR')
    if override:
        return Path(override)
    return tn_root() / 'watermarks'


def _watermark_path(stream_id: str) -> Path:
    return _watermark_dir() / f'{stream_id}.json'


def load_tn_watermark(stream_id: str) -> dict | None:
    """Last tip we published for this stream: observation_date, value, published_at.

    By default TN stores the publish time as event_time, so the observation
    day has to live beside the writer.
    """
    path = _watermark_path(stream_id)
    try:
        with path.open() as f:
            data = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return None
    if not isinstance(data, dict) or 'observation_date' not in data:
        return None
    return data


def save_tn_watermark(stream_id: str, observation_date: str, value, published_at: str) -> None:
    directory = _watermark_dir()
    directory.mkdir(parents=True, exist_ok=True)
    payload = {
        'observation_date': observation_date,
        'value': float(value) if _is_number(value) else value,
        'published_at': published_at,
    }
    path = _watermark_path(stream_id)
    tmp = path.with_suffix('.json.tmp')
    with tmp.open('w') as f:
        json.dump(payload, f)
    tmp.replace(path)


def _is_number(value) -> bool:
    try:
        float(value)
    except (TypeError, ValueError):
        return False
    return True


def _oracle_tip(data: pd.DataFrame) -> tuple[str, object] | None:
    """Newest observation as (YYYY-MM-DD, value). Empty frame → None."""
    if data is None or data.empty:
        return None
    if 'date' not in data.columns or 'value' not in data.columns:
        raise ValueError("TN write requires 'date' and 'value' columns")
    tip = data.sort_values('date').tail(1)
    obs = pd.to_datetime(tip['date'].iloc[0])
    return obs.strftime('%Y-%m-%d'), tip['value'].iloc[0]


def _should_skip_oracle_tip(obs_date: str, tip_value, watermark: dict | None) -> bool:
    """Skip when obs_date is on or before the watermark's observation day.

    Oracle tips are once-per-observation-day: markets settle on the first print, and
    a same-day recompute must not mint a second on-chain event_time (see
    trufnetwork/truf-data-provider#823 / #841). An older tip (e.g. a rerun with an
    earlier end_date) must also skip — publishing it would rewind the watermark and
    cause the current day to print twice. A newer observation day still publishes,
    including a flat print. No watermark means we have not published this tip state
    yet. YYYY-MM-DD strings compare lexicographically.

    tip_value is unused; kept so drain/write call sites stay stable.
    """
    if not watermark:
        return False
    published = watermark.get('observation_date')
    if not published:
        return False
    return obs_date <= published


def _wait_for_tx(client, tx, timeout=TX_TIMEOUT):
    """Wait for a transaction with a hard timeout to prevent indefinite blocking."""
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(client.wait_for_tx, tx)
        future.result(timeout=timeout)


def _run_in_daemon_thread(fn, *args):
    """Run fn in a daemon thread and return a queue yielding ('ok', result) or
    ('err', exception). Deliberately not concurrent.futures.ThreadPoolExecutor:
    its context manager calls shutdown(wait=True) on exit, which blocks until
    the submitted call finishes even after future.result(timeout=...) already
    raised — silently defeating a timeout against a call that never returns.
    A daemon thread has no such join-on-exit."""
    result_q: "queue.Queue" = queue.Queue(maxsize=1)

    def _runner():
        try:
            result_q.put(('ok', fn(*args)))
        except BaseException as e:  # noqa: BLE001 - forward any failure to the waiter
            result_q.put(('err', e))

    threading.Thread(target=_runner, daemon=True).start()
    return result_q


class _StderrHeartbeat:
    """Tees the process's stderr fd through a pipe to detect *inactivity*.

    The TN SDK's Go layer writes bulk_inserter progress/retry lines straight
    to the OS stderr fd (there is no Python-visible progress callback), so
    this is the only way to distinguish "still working, just slow" from
    "genuinely stuck" for a call whose total duration is expected to vary
    from seconds to hours depending on batch size. Every line observed is
    forwarded to the original fd so external log capture (e.g. Prefect) is
    unaffected.
    """

    def __init__(self):
        self.last_activity = time.monotonic()
        self._lock = threading.Lock()

    def idle_seconds(self) -> float:
        with self._lock:
            return time.monotonic() - self.last_activity

    def __enter__(self):
        self._saved_fd = os.dup(2)
        self._read_fd, self._write_fd = os.pipe()
        os.dup2(self._write_fd, 2)
        self._thread = threading.Thread(target=self._pump, daemon=True)
        self._thread.start()
        return self

    def _pump(self):
        while True:
            try:
                chunk = os.read(self._read_fd, 4096)
            except OSError:
                break
            if not chunk:
                break
            with self._lock:
                self.last_activity = time.monotonic()
            try:
                os.write(self._saved_fd, chunk)
            except OSError:
                pass

    def __exit__(self, *exc_info):
        os.dup2(self._saved_fd, 2)
        os.close(self._write_fd)
        self._thread.join(timeout=5)
        os.close(self._saved_fd)
        try:
            os.close(self._read_fd)
        except OSError:
            pass
        return False


def _insert_all_with_timeout(
    inserter: BulkInserter,
    batches: list,
    idle_timeout=BULK_INSERT_IDLE_TIMEOUT,
    poll_interval=BULK_INSERT_POLL_INTERVAL,
):
    """Run BulkInserter.insert_all guarding against a stalled call rather than
    a long-but-progressing one. Raises TimeoutError if no bulk_inserter log
    line (progress tick or retry warning) has been observed for idle_timeout
    seconds, so a genuinely stuck call gets reported instead of blocking the
    flow forever, while a legitimately long large-batch insert is left alone
    as long as it keeps emitting activity."""
    result_q = _run_in_daemon_thread(inserter.insert_all, batches)
    with _StderrHeartbeat() as heartbeat:
        while True:
            try:
                status, value = result_q.get(timeout=poll_interval)
            except queue.Empty:
                idle = heartbeat.idle_seconds()
                if idle >= idle_timeout:
                    raise TimeoutError(
                        f"BulkInserter idle for {int(idle)}s with no progress/retry "
                        f"output — treating as stuck"
                    )
                continue
            if status == 'err':
                raise value
            return value


def _handle_failure(logger: Logger, context: str, stream_id, columns: list[str]):
    logger.log_error(f"Stream: {stream_id} with [{context}] Failed:\n{traceback.format_exc()}")
    return pd.DataFrame(columns=columns)

class ConnectorBatch(RecordBatch):
    data_provider: str

class TNConnector(Connector):
    def __init__(self, private_key: str = TN_PRIVATE_KEY, endpoint: str = TN_ENDPOINT, **kwargs):
        super().__init__()
        providers_map = PROVIDERS_MAP | kwargs.get('providers_map', {})

        self.client = TNClient(endpoint, private_key)
        self.endpoint = endpoint
        self.providers = providers_map
        self._batch_buffer: dict[str, List[ConnectorBatch]] = {}
        self.batch_size = 10
        self.batchInserter = BulkInserter(self.client, self.batch_size)
        self._signers: dict[str, tuple] = {}

    def _signer(self, provider: str) -> tuple:
        """Client and inserter that sign for ``provider``.

        Streams of a provider listed in PROVIDER_KEY_ENVS are never signed with
        the default key: a missing, malformed or mismatched key raises
        MissingSignerKey.
        """
        provider = provider.lower()
        env = PROVIDER_KEY_ENVS.get(provider)
        if env is None:
            return self.client, self.batchInserter
        if provider not in self._signers:
            key = os.environ.get(env)
            if not key:
                raise MissingSignerKey(f'{env} is not set; cannot sign for {provider}')
            try:
                client = TNClient(self.endpoint, key)
                account = client.get_current_account().lower()
            except Exception as e:
                # The SDK error can quote part of the key; log only its type.
                raise MissingSignerKey(f'{env} is not a usable key ({type(e).__name__})') from None
            if account != provider:
                raise MissingSignerKey(f'{env} derives to {account}, not {provider}')
            self._signers[provider] = (client, BulkInserter(client, self.batch_size))
        return self._signers[provider]

    def read_all(self, *args, **kwargs):
        if 'kwargs' in kwargs and isinstance(kwargs['kwargs'], dict):
            kwargs = kwargs['kwargs']

        raw_stream_id, method, data_provider = parse_stream_id(args[0], self.providers)
        stream_id = generate_stream_id(raw_stream_id)

        date_from = date_to_unix(kwargs.get('date_from','2010-01-01'))
        if 'date_to' not in kwargs:
            # If date_to is not provided, use the current date
            # This is to ensure that we always have a valid date range
            # and avoid issues with missing data.
           date_to = date_to_unix(datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),'%Y-%m-%d %H:%M:%S')
        else:
            date_to = date_to_unix(kwargs.get('date_to'))
    
        base_time = date_to_unix(kwargs.get('base_time'))
        frozen_at = date_to_unix(kwargs.get('frozen_at'))

        if method == 'getRecords':
            return self.readRecords(stream_id, data_provider, date_from, date_to)
        elif method == 'getIndexChange':
            return self.readIndexChange(stream_id, data_provider, date_from, date_to, base_time, frozen_at)
        elif method == 'get_divergence_index_change':
            return self.readCustomIndexChange('get_divergence_index_change', date_from, date_to, base_time, frozen_at)
        else:
            raise ValueError(f"Unknown method: {method}. Supported methods are 'getRecords' and 'getIndexChange'.")


    def readRecords(self, stream_id, data_provider, date_from=None, date_to=None):
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                batches = self.gen_batch(date_from, date_to)

                all_dfs = []
                for batch_from, batch_to in batches:
                    records = self.client.get_records(
                        stream_id=stream_id,
                        data_provider=data_provider,
                        date_from=batch_from,
                        date_to=batch_to
                    )

                    if len(records):
                        df = pd.DataFrame(
                            [(r.EventTime, r.Value) for r in records],
                            columns=['EventTime', 'Value']
                        )
                    else:
                        df = pd.DataFrame(records, columns=['EventTime', 'Value'])
                    if not df.empty:
                        df['EventTime'] = df['EventTime'].apply(
                            lambda ts: datetime.fromtimestamp(int(ts), tz=timezone.utc)
                                            .replace(minute=0, second=0, tzinfo=None)
                        )

                    df = df.rename(columns={
                        'EventTime': 'date',
                        'Value': 'value'
                    })
                    df['created_at'] = datetime.now(timezone.utc).replace(tzinfo=None)
                    df['value'] = df['value'].astype(float)

                    all_dfs.append(df)

                if all_dfs:
                    return pd.concat(all_dfs, ignore_index=True)
                else:
                    # empty result
                    return pd.DataFrame(columns=['date', 'value', 'created_at'])
            except RuntimeError as e:
                msg = str(e)
                if "Stream not found" in msg:
                    # instead of error, just log debug and return empty
                    self.logging_manager.log_debug(
                        f"Stream not found {stream_id} (skipping read): {msg}"
                    )
                    return pd.DataFrame(columns=['date', 'value', 'created_at'])
                
                if "RPC timeout" in msg or "code = -32001" in msg:
                    if attempt < MAX_RETRIES:
                        self.logging_manager.log_warning(
                            f"[Attempt {attempt} on {stream_id}] RPC timeout, retrying in {QUERY_DELAY*attempt}s..."
                        )
                        time.sleep(QUERY_DELAY * attempt)
                        continue
                    else:
                        return _handle_failure(self.logging_manager, "readIndexChange", stream_id, ['date', 'value', 'created_at'])
                raise
            except Exception as e:
                if attempt < MAX_RETRIES:
                    self.logging_manager.log_exception(
                        f"[Attempt {attempt} on {stream_id}] Error reading records: {e}"
                    )
                    time.sleep(QUERY_DELAY * attempt)
                else:
                    return _handle_failure(self.logging_manager, "readRecords", stream_id, ['date', 'value', 'created_at'])      
    
    def readIndexChange(self, stream_id, data_provider, date_from=None, date_to=None, base_date = None, frozen_at=None):
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                batches = self.gen_batch(date_from, date_to)

                all_dfs = []
                for batch_from, batch_to in batches:
                    records = self.client.get_index(
                        stream_id=stream_id,
                        data_provider=data_provider,
                        date_from=batch_from,
                        date_to=batch_to,
                        frozen_at= frozen_at,
                        base_date= base_date
                    )

                    if len(records):
                        df = pd.DataFrame(
                            [(r.EventTime, r.Value) for r in records],
                            columns=['EventTime', 'Value']
                        )
                    else:
                        df = pd.DataFrame(records, columns=['EventTime', 'Value'])
                    if not df.empty:
                        df['EventTime'] = df['EventTime'].apply(
                            lambda ts: datetime.fromtimestamp(int(ts), tz=timezone.utc)
                                            .replace(minute=0, second=0, tzinfo=None)
                        )

                    df = df.rename(columns={
                        'EventTime': 'date',
                        'Value': 'value'
                    })
                    df['created_at'] = datetime.now(timezone.utc).replace(tzinfo=None)
                    df['value'] = df['value'].astype(float)

                    all_dfs.append(df)

                if all_dfs:
                    return pd.concat(all_dfs, ignore_index=True)
                else:
                    # empty result
                    return pd.DataFrame(columns=['date', 'value', 'created_at'])
            except RuntimeError as e:
                msg = str(e)
                if "Stream not found" in msg:
                    # instead of error, just log debug and return empty
                    self.logging_manager.log_debug(
                        f"Stream not found {stream_id} (skipping read): {msg}"
                    )
                    return pd.DataFrame(columns=['date', 'value', 'created_at'])
                
                if "RPC timeout" in msg or "code = -32001" in msg:
                    if attempt < MAX_RETRIES:
                        self.logging_manager.log_warning(
                            f"[Attempt {attempt} on {stream_id}] RPC timeout, retrying in {QUERY_DELAY*attempt}s..."
                        )
                        time.sleep(QUERY_DELAY * attempt)
                        continue
                    else:
                        return _handle_failure(self.logging_manager, "readIndexChange", stream_id, ['date', 'value', 'created_at'])
                raise
            except Exception as e:
                if attempt < MAX_RETRIES:
                    self.logging_manager.log_exception(
                        f"[Attempt {attempt} on {stream_id}] Error reading index change: {e}"
                    )
                    time.sleep(QUERY_DELAY * attempt)
                else:
                    _handle_failure(self.logging_manager, "readIndexChange", stream_id, ['date', 'value', 'created_at'])
    
    def readCustomIndexChange(self, procedure: str, date_from=None, date_to=None, base_date = None, frozen_at=None):
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                year_in_seconds = 31_536_000
                batches = self.gen_batch(date_from, date_to, year_in_seconds)

                all_dfs = []
                for batch_from, batch_to in batches:
                    records = self.client.call_procedure(procedure, [
                        batch_from,
                        batch_to,
                        base_date,
                        frozen_at,
                        year_in_seconds
                    ])

                    df = pd.DataFrame(records['values'], columns=records['column_names'])
                    if not df.empty:
                        df['event_time'] = df['event_time'].apply(
                            lambda ts: datetime.fromtimestamp(int(ts), tz=timezone.utc)
                                            .replace(minute=0, second=0, tzinfo=None)
                        )

                    df = df.rename(columns={
                        'event_time': 'date',
                        'value': 'value'
                    })
                    df['created_at'] = datetime.now(timezone.utc).replace(tzinfo=None)
                    df['value'] = df['value'].astype(float)

                    all_dfs.append(df)

                if all_dfs:
                    return pd.concat(all_dfs, ignore_index=True)
                else:
                    # empty result
                    return pd.DataFrame(columns=['date', 'value', 'created_at'])
            except RuntimeError as e:
                msg = str(e)
                if "Stream not found" in msg:
                    # instead of error, just log debug and return empty
                    self.logging_manager.log_debug(
                        f"Stream not found {procedure} (skipping read): {msg}"
                    )
                    return pd.DataFrame(columns=['date', 'value', 'created_at'])
                if "RPC timeout" in msg or "code = -32001" in msg:
                    if attempt < MAX_RETRIES:
                        self.logging_manager.log_warning(
                            f"[Attempt {attempt} on {procedure}] RPC timeout, retrying in {QUERY_DELAY*attempt}s..."
                        )
                        time.sleep(QUERY_DELAY * attempt)
                        continue
                    else:
                        return _handle_failure(self.logging_manager, "readIndexChange", procedure, ['date', 'value', 'created_at'])
                raise
            except Exception as e:
                if attempt < MAX_RETRIES:
                    self.logging_manager.log_exception(
                        f"[Attempt {attempt} on {procedure}] Error reading custom index change: {e}"
                    )
                    time.sleep(QUERY_DELAY * attempt)
                else:
                    return _handle_failure(self.logging_manager, "readCustomIndexChange",procedure, ['date', 'value', 'created_at'])

    def write_all(
            self,
            data,
            *args,
            **kwargs
    ) -> None:
        self.logging_manager.log_info('Saving data to TN database...')
        if 'kwargs' in kwargs and isinstance(kwargs['kwargs'], dict):
            nested_kwargs = kwargs.pop('kwargs')
            kwargs = {**kwargs, **nested_kwargs}

        finalize    = kwargs.pop('finalize', False)
        table       = kwargs.pop('key', kwargs.pop('table', None))
        insert_mode   = kwargs.pop('if_exists', 'append')
        batch_key   = kwargs.pop('batch_key', None)
        # Default: oracle tip only. live mode stamps event_time=now() here.
        # stage mode stores the tip value and stamps event_time at drain time.
        # broadcast_history=True pushes the full dated series (legacy).
        broadcast_history = kwargs.pop('broadcast_history', False)
        # stamp_observation_date=True stamps the tip at its observation date
        # instead of publish time, in both live and stage mode.
        stamp_observation_date = kwargs.pop('stamp_observation_date', False)
        write_mode = tn_write_mode()

        if table is None and len(args) > 0:
            table = args[0]

        raw_stream_id, _, data_provider = parse_stream_id(table, self.providers)
        stream_id = generate_stream_id(raw_stream_id)
        buffer_key = batch_key or stream_id

        is_empty = data is None or (isinstance(data, pd.DataFrame) and data.empty)
        if not is_empty:
            data = data.reset_index()
            data['date'] = pd.to_datetime(data['date'])
            obs_date = None
            if broadcast_history:
                data['date'] = data['date'].astype('int64') // 10**9
                records = data[['date', 'value']].to_dict(orient='records')
            else:
                tip = _oracle_tip(data)
                if tip is None:
                    records = []
                    obs_date = None
                else:
                    obs_date, tip_value = tip
                    watermark = load_tn_watermark(stream_id)
                    if _should_skip_oracle_tip(obs_date, tip_value, watermark):
                        self.logging_manager.log_info(
                            f'Oracle tip unchanged for {table} '
                            f'(observation_date={obs_date}, value={tip_value}); skipping write'
                        )
                        records = []
                    else:
                        if stamp_observation_date:
                            records = _observation_tip_records(obs_date, tip_value)
                            self.logging_manager.log_info(
                                f'Oracle tip mode: 1 record event_time={obs_date} for {table}'
                            )
                        elif write_mode == 'stage':
                            records = [{
                                'value': float(tip_value) if _is_number(tip_value) else tip_value,
                            }]
                            self.logging_manager.log_info(
                                f'Oracle tip staged for {table} '
                                f'observation_date={obs_date} (event_time set at broadcast)'
                            )
                        else:
                            records = _oracle_tip_records(data)
                            self.logging_manager.log_info(
                                f'Oracle tip mode: 1 record event_time=now() for {table} '
                                f'observation_date={obs_date}'
                            )

            if records:
                if buffer_key not in self._batch_buffer:
                    self._batch_buffer[buffer_key] = []
                entry = {
                    'stream_id': stream_id,
                    'table': table,
                    'inputs': records,
                    'data_provider': data_provider,
                    'rewrite_event_time': write_mode == 'stage' and not broadcast_history and not stamp_observation_date,
                }
                if not broadcast_history and obs_date is not None:
                    entry['observation_date'] = obs_date
                self._batch_buffer[buffer_key].append(entry)

        if finalize and buffer_key not in self._batch_buffer:
            self.logging_manager.log_info(f'No buffered data for {buffer_key}, skipping finalization')
            return

        if finalize:
            self.logging_manager.log_info(f'Finalizing batch insert for: {buffer_key}')
            batches = self._batch_buffer.pop(buffer_key)
            if write_mode == 'stage':
                path = stage_batches(buffer_key, batches, insert_mode)
                self.logging_manager.log_info(f'Staged TN batch for: {buffer_key} → {path}')
                return
            self.insert_batches(batches, buffer_key, insert_mode)

    def drain_pending(self, select: StreamSelector, label: str = 'scheduled') -> bool:
        """Broadcast staged tips that ``select(batch_key, table)`` accepts.

        Rejected streams stay in ``pending/`` for a later drain.

        Returns True when there was nothing to send or every insert group
        finished (confirmed, or broadcast but unconfirmed). Tips already stored
        in the watermark are not sent again. Older files stay in ``pending/``
        until the newest insert finishes. ``if_exists=replace`` applies only to
        the streams that asked for it.
        """
        root = tn_root()
        recover_processing(root)
        payloads, bad = read_actionable(root)
        for path, err in bad:
            self.logging_manager.log_error(f'Invalid staged TN file {path}: {err}')
            if path.parent.name != 'failed':
                relocate(path, root / 'failed')

        plan = plan_drain(payloads, select)
        by_path = {path: payload for path, payload in payloads}
        for held_path in split_held(plan, by_path, root):
            self.logging_manager.log_info(f'Kept unscheduled TN streams pending in {held_path}')
        send, skipped = unpublished_streams(
            plan.streams, load_tn_watermark, _should_skip_oracle_tip,
        )
        if skipped:
            self.logging_manager.log_info(
                f'Skipping {len(skipped)} staged TN stream(s) already in the watermark'
            )
        send_ids = {stream.get('stream_id') for stream in send}

        def _owns_unsent(path: Path) -> bool:
            payload = by_path.get(path) or {}
            return any(
                stream.get('stream_id') in send_ids
                for stream in payload.get('streams') or []
            )

        already_published = [path for path in plan.source_files if not _owns_unsent(path)]
        files_to_send = [path for path in plan.source_files if _owns_unsent(path)]

        if not files_to_send:
            for path in already_published + plan.superseded_files:
                relocate(path, root / 'done')
            self.logging_manager.log_info(f'No staged TN batches for {label}')
            return True

        for path in already_published:
            relocate(path, root / 'done')

        event_time = int(datetime.now(timezone.utc).timestamp())
        claimed: list[tuple[Path, dict]] = []
        for path in files_to_send:
            payload = by_path[path]
            new_path = relocate(path, root / 'processing')
            freeze_event_time(payload, event_time)
            write_payload(new_path, payload)
            claimed.append((new_path, payload))

        grouped = group_send_batches(send)

        unconfirmed: list = []
        failed = False
        for mode in ('append', 'replace'):
            group = grouped[mode]
            if not group:
                continue
            status = self.insert_batches(group, f'drain-{label}-{mode}', mode)
            if status == 'unconfirmed':
                unconfirmed.extend(group)
            elif status != 'ok':
                failed = True
                break

        if failed:
            _save_batch_watermarks(unconfirmed)
            for path, _payload in claimed:
                relocate(path, root / 'failed')
            return False

        _save_batch_watermarks(unconfirmed)
        for path, _payload in claimed:
            relocate(path, root / 'done')
        for path in plan.superseded_files:
            relocate(path, root / 'done')
        sent = len(grouped['append']) + len(grouped['replace'])
        self.logging_manager.log_info(
            f'Broadcast {sent} staged TN stream(s) for {label}'
        )
        return True

    def insert_batches(self, batches: list, buffer_key: str, insert_mode: str) -> str:
        """Insert prepared records, each stream signed by the wallet that owns it.

        Returns ``ok`` after a confirmed slot-0 insert (watermark saved),
        ``unconfirmed`` when every tx was broadcast but confirmation timed out
        (caller saves the watermark and must not retry with a new event_time),
        or ``failed`` when the insert did not finish. With several owners, the
        worst status wins.
        """
        by_provider: dict[str, list] = {}
        for batch in batches:
            # Staged files keep the provider from when they were written.
            provider = stream_provider(batch['stream_id'], batch['data_provider']).lower()
            by_provider.setdefault(provider, []).append({**batch, 'data_provider': provider})

        statuses = []
        for provider, group in by_provider.items():
            try:
                client, inserter = self._signer(provider)
            except MissingSignerKey as e:
                self.logging_manager.log_error(
                    f'Not writing {len(group)} stream(s) of {buffer_key}: {e}'
                )
                statuses.append('failed')
                continue
            statuses.append(self._insert_signed(group, buffer_key, insert_mode, client, inserter))

        for status in ('failed', 'unconfirmed'):
            if status in statuses:
                return status
        return 'ok'

    def _insert_signed(self, batches: list, buffer_key: str, insert_mode: str, client, inserter) -> str:
        stream_infos: List[StreamLocatorInput] = [
                {'stream_id': batch['stream_id'], 'data_provider': batch['data_provider']}
                for batch in batches
            ]

        exists_result = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                exists_result = client.batch_stream_exists(stream_infos)
                break
            except Exception as e:
                self.logging_manager.log_exception(
                    f"[Attempt {attempt}] Error checking stream existence: {e}"
                )
                if attempt < MAX_RETRIES:
                    time.sleep(RETRY_DELAY * attempt)
                else:
                    self.logging_manager.log_warning(
                        f"Could not check stream existence after {MAX_RETRIES} attempts — skipping batch insert for: {buffer_key}"
                    )
                    return 'failed'

        # filter the streams that needs to be created or removed
        streams_to_create: List[StreamDefinitionInput] = []
        for result in exists_result:
            sid = result['stream_id']
            if not result['exists']:
                streams_to_create.append(StreamDefinitionInput(stream_id=sid, stream_type=STREAM_TYPE_PRIMITIVE))
            elif insert_mode == 'replace':
                self.drop_stream(sid, client)
                streams_to_create.append(StreamDefinitionInput(stream_id=sid, stream_type=STREAM_TYPE_PRIMITIVE))

        # create streams that are not deployed
        if streams_to_create:
            self.batch_create_streams(streams_to_create, client)

        # Merge all buffered records per stream (preserving order for revision detection)
        stream_merged: dict[str, list[dict]] = {}
        for batch in batches:
            sid = batch['stream_id']
            if sid not in stream_merged:
                stream_merged[sid] = []
            stream_merged[sid].extend(batch['inputs'])

        # Split each stream into revision slots (slot 0 = unique dates, slot 1+ = revisions)
        stream_slots: dict[str, list[list[dict]]] = {
            sid: _split_revision_slots(records)
            for sid, records in stream_merged.items()
        }
        max_slots = max((len(slots) for slots in stream_slots.values()), default=0)

        # Slot 0 (first occurrence of each date) → BulkInserter for efficiency
        slot0_batches: List[RecordBatch] = [
            {'stream_id': sid, 'inputs': slots[0]}
            for sid, slots in stream_slots.items()
            if slots
        ]

        inserted = False
        try:
            tx_hashes = _insert_all_with_timeout(inserter, slot0_batches)
            inserted = True
            self.logging_manager.log_info(
                f'Data saved to TN database successfully. {len(tx_hashes)} tx(s) submitted for: {buffer_key}'
            )
            time.sleep(2)
        except TimeoutError as e:
            self.logging_manager.log_error(
                f"BulkInserter for '{buffer_key}' stalled ({e}) — {len(slot0_batches)} stream(s) — "
                f"skipping finalization for this batch instead of blocking the flow indefinitely. "
                f"Likely a stuck nonce-retry loop in the TN SDK; verify chain state for this account "
                f"before re-running."
            )
            return 'failed'
        except BulkInsertError as e:
            if e.drain_failure:
                self.logging_manager.log_warning(
                    f"BulkInserter for '{buffer_key}' broadcast all {len(e.tx_hashes)} tx(s) "
                    f"but timed out waiting for confirmation: {e}"
                )
                return 'unconfirmed'
            self.logging_manager.log_error(
                f"BulkInserter failed for '{buffer_key}' at chunk {e.failed_chunk_index} "
                f"({len(e.tx_hashes)} tx(s) succeeded before failure): {e}"
            )
            time.sleep(2)
            return 'failed'

        if inserted:
            _save_batch_watermarks(batches)

        # Revision slots (1+) → insert_records per stream to preserve each revision
        # at a distinct block height for frozen_at queries
        if max_slots > 1:
            self.logging_manager.log_info(
                f'Inserting {max_slots - 1} revision slot(s) for {len(stream_slots)} stream(s): {buffer_key}'
            )
            for slot_idx in range(1, max_slots):
                for sid, slots in stream_slots.items():
                    if slot_idx < len(slots):
                        slot_records = slots[slot_idx]
                        for i in range(0, len(slot_records), self.batch_size):
                            chunk = slot_records[i:i + self.batch_size]
                            try:
                                tx = client.insert_records(sid, chunk)
                                _wait_for_tx(client, tx)
                            except concurrent.futures.TimeoutError:
                                self.logging_manager.log_warning(
                                    f"insert_records revision slot {slot_idx} chunk {i // self.batch_size} for stream '{sid}' timed out after {TX_TIMEOUT}s."
                                )
                            except Exception as e:
                                self.logging_manager.log_error(
                                    f"insert_records revision slot {slot_idx} chunk {i // self.batch_size} for stream '{sid}' failed: {e}"
                                )

        return 'ok' if inserted else 'failed'

    def gen_batch(self, date_from, date_to, interval = 31_536_000):
        batches = []
        
        if date_from and date_to:
            start = date_from  # start from the next second
            end   = date_to
            while start < end:
                batch_end = min(start + interval, end)
                batches.append((start, batch_end))
                start = batch_end + 1
        else:
            # no batching needed, one single call
            batches = [(date_from, date_to)]
        
        return batches

    def drop_stream(self, stream_id: str, client=None):
        client = client or self.client
        self.logging_manager.log_info(f"Dropping stream '{stream_id}'...")
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                drop_tx = client.destroy_stream(stream_id)
                _wait_for_tx(client, drop_tx)
                self.logging_manager.log_info(f"Stream '{stream_id}' dropped successfully.")
                return
            except concurrent.futures.TimeoutError:
                self.logging_manager.log_warning(
                    f"[Attempt {attempt}] Drop stream '{stream_id}' timed out after {TX_TIMEOUT}s."
                )
            except Exception as e:
                self.logging_manager.log_error(f"[Attempt {attempt}] Error dropping stream '{stream_id}': {e}")
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY * attempt)
            else:
                raise RuntimeError(f"Drop stream '{stream_id}' failed after {MAX_RETRIES} attempts.")

    def batch_create_streams(self, stream_ids: list[StreamDefinitionInput], client=None):
        client = client or self.client
        self.logging_manager.log_info("Creating streams")
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                stream_tx = client.batch_deploy_streams(stream_ids)
                _wait_for_tx(client, stream_tx)
                log_msg = "Streams created successfully:\n" + "\n".join(f" - {s['stream_id']}" for s in stream_ids)
                self.logging_manager.log_info(log_msg)
                return
            except concurrent.futures.TimeoutError:
                self.logging_manager.log_warning(
                    f"[Attempt {attempt}] Stream creation timed out after {TX_TIMEOUT}s."
                )
            except Exception as e:
                self.logging_manager.log_exception(
                    f"[Attempt {attempt}] Error creating streams: {e}"
                )
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY * attempt)
            else:
                raise RuntimeError(f"Stream creation failed after {MAX_RETRIES} attempts.")


