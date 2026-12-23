"""GitHub Actions execution runner for TrendRadar 金融早晚报.

Keeps app/ completely untouched (preserving app-sha256.json integrity) while
adapting scheduling, dual-Bark delivery labeling, distributed slot locking, and
state/archive persistence for GitHub Actions (orphan `state` branch or local
directory store for offline testing).
"""
from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
APP_DIR = ROOT / 'app'
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

os.environ.setdefault('LITELLM_LOCAL_MODEL_COST_MAP', 'True')

import markets as m  # noqa: E402

STATE = 'runtime/state.json'
CACHE = ('finance-sent.cache', 'fred-sent.cache')
SCHEDULED_HOURS = (8, 20)
DEFAULT_SLOT_WINDOW_MINUTES = 60
MIN_SLOT_WINDOW_MINUTES = 1
# Cap below 4h so morning (08:00..11:59) stays < 14:00 (早报) and evening
# (20:00..23:59) never crosses Beijing midnight into the next calendar day.
MAX_SLOT_WINDOW_MINUTES = 239
DEFAULT_ARCHIVE_KEEP_DAYS = 30

CRON_TO_BEIJING_HOUR = {
    '0 0 * * *': 8,
    '3 0 * * *': 8,
    '37 0 * * *': 8,
    '0 12 * * *': 20,
    '3 12 * * *': 20,
    '37 12 * * *': 20,
}
COMBINED_CRONS = {'0 0,12 * * *'}

SAFE_ERROR_RE = re.compile(
    r'('
    r'store path|storage roundtrip|manifest mismatch|window config|schedule config|'
    r'lock push failed|state push failed|git sync failed|'
    r'FRED API [\w ]{1,30}|no usable market channels|DeepSeek|Bark|'
    r'state file|state format|(read|write) [\w./-]+ \d{3}'
    r')'
)


def encode(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode('utf-8')


def require(ok, label: str) -> None:
    if not ok:
        raise RuntimeError(label)


def parse_window_minutes(raw: str | int | None = None) -> int:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return DEFAULT_SLOT_WINDOW_MINUTES
    try:
        val = int(str(raw).strip())
    except ValueError as exc:
        raise RuntimeError('window config') from exc
    require(MIN_SLOT_WINDOW_MINUTES <= val <= MAX_SLOT_WINDOW_MINUTES, 'window config')
    return val


def parse_keep_days(raw: str | int | None = None) -> int:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return DEFAULT_ARCHIVE_KEEP_DAYS
    try:
        val = int(str(raw).strip())
    except ValueError as exc:
        raise RuntimeError('window config') from exc
    require(val >= 1, 'window config')
    return val


def validate_manifest(root: Path = ROOT) -> int:
    manifest_path = root / 'app-sha256.json'
    entries = json.loads(manifest_path.read_text(encoding='utf-8'))
    app_root = (root / 'app').resolve()
    for rel, expected_digest in entries.items():
        rel_path = Path(rel)
        target = app_root / rel_path
        require(
            not rel_path.is_absolute()
            and '..' not in rel_path.parts
            and target.is_file()
            and not target.is_symlink()
            and app_root in target.resolve().parents,
            'manifest mismatch',
        )
        actual = hashlib.sha256(target.read_bytes()).hexdigest()
        require(actual == expected_digest, 'manifest mismatch')
    return len(entries)


def validate_state(s: dict) -> dict:
    require(isinstance(s, dict) and s.get('schema') == 1 and type(s.get('active')) is bool, 'state format')
    for name in CACHE:
        require(isinstance(s.get(name), dict), 'state file')
    news_cache, fred_cache = s[CACHE[0]], s[CACHE[1]]
    require(
        all(
            re.fullmatch(r'[0-9a-f]{64}', k) and type(v) in (float, int) and math.isfinite(v)
            for k, v in news_cache.items()
        ),
        'state file',
    )
    require(
        set(fred_cache) <= {'CPIAUCSL', 'PPIFIS', 'PAYEMS'}
        and all(re.fullmatch(r'[0-9a-f]{64}', v) for v in fred_cache.values()),
        'state file',
    )
    return s


def resolve_slot(
    now: dt.datetime,
    schedule_expr: str | None = None,
    window_minutes: int | None = None,
) -> dict | None:
    """Resolve canonical Beijing slot (YYYY-MM-DD/08 or YYYY-MM-DD/20).

    Distinguishes the two cron triggers (`0 0 * * *` -> 08:00 CST,
    `0 12 * * *` -> 20:00 CST) and enforces a configurable delay tolerance
    window (default 60 minutes, matching original app/runner.py hour gating).
    Returns None if outside the allowed window or mismatched with schedule_expr.
    """
    if now.tzinfo is None:
        now = now.replace(tzinfo=m.zone)
    else:
        now = now.astimezone(m.zone)

    win = parse_window_minutes(window_minutes)
    expr = (schedule_expr or '').strip()

    if not expr or expr in COMBINED_CRONS:
        candidate_hours = SCHEDULED_HOURS
    elif expr in CRON_TO_BEIJING_HOUR:
        candidate_hours = (CRON_TO_BEIJING_HOUR[expr],)
    else:
        raise RuntimeError('schedule config')

    for hour in candidate_hours:
        anchor = now.replace(hour=hour, minute=0, second=0, microsecond=0)
        delta_seconds = (now - anchor).total_seconds()
        if 0 <= delta_seconds < win * 60:
            slot = f'{anchor:%Y-%m-%d}/{hour:02d}'
            return {
                'slot': slot,
                'hour': hour,
                'date': anchor.strftime('%Y-%m-%d'),
                'delay_seconds': int(delta_seconds),
                'window_minutes': win,
                'schedule': expr or 'manual',
            }
    return None


def merge_states(base: dict, incoming: dict, *, prefer_active: bool | None = None) -> dict:
    """Safely merge two validated state dictionaries without losing seen hashes."""
    validate_state(base)
    validate_state(incoming)
    merged_news = dict(base[CACHE[0]])
    for k, v in incoming[CACHE[0]].items():
        merged_news[k] = max(v, merged_news.get(k, 0))
    merged_fred = dict(base[CACHE[1]])
    merged_fred.update(incoming[CACHE[1]])

    slots = [x for x in (base.get('last_slot'), incoming.get('last_slot')) if x]
    result = {
        'schema': 1,
        'active': base['active'] if prefer_active is None else prefer_active,
        CACHE[0]: merged_news,
        CACHE[1]: merged_fred,
    }
    if slots:
        result['last_slot'] = max(slots)
    return validate_state(result)


class LocalStateStore:
    """Local persistent store with atomic O_CREAT|O_EXCL slot locking."""

    def __init__(self, root: Path | str):
        self.root = Path(root).resolve()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)

    def sync(self) -> None:
        return None

    def _path(self, name: str) -> Path:
        rel = Path(name)
        require(not rel.is_absolute() and '..' not in rel.parts, 'store path')
        target = (self.root / rel).resolve()
        require(self.root in target.parents, 'store path')
        return target

    def get(self, name: str, optional: bool = False) -> bytes | None:
        target = self._path(name)
        if not target.is_file():
            if optional:
                return None
            raise RuntimeError('read ' + name + ' 404')
        return target.read_bytes()

    def put(self, name: str, body: bytes, create: bool = False) -> bool:
        target = self._path(name)
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if create:
            try:
                fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError:
                return False
            try:
                with os.fdopen(fd, 'wb') as f:
                    f.write(body)
                    f.flush()
                    os.fsync(f.fileno())
            except Exception:
                target.unlink(missing_ok=True)
                raise
            return True

        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
            tmp_name = f.name
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, target)
        return True

    def claim_slot(self, slot: str, body: bytes) -> bool:
        return self.put('slots/' + slot + '.json', body, create=True)

    def flush(
        self,
        message: str,
        *,
        pending_state: dict | None = None,
        pending_files: dict[str, bytes] | None = None,
        preserve_remote_active: bool = False,
        prune_today: dt.date | None = None,
        keep_days: int = DEFAULT_ARCHIVE_KEEP_DAYS,
    ) -> None:
        if pending_files:
            for name, content in pending_files.items():
                self.put(name, content)
        if pending_state is not None:
            if preserve_remote_active:
                remote_raw = self.get(STATE, optional=True)
                if remote_raw is not None:
                    remote_state = validate_state(json.loads(remote_raw))
                    pending_state = merge_states(remote_state, pending_state, prefer_active=remote_state['active'])
            validate_state(pending_state)
            self.put(STATE, encode(pending_state))
        if prune_today is not None:
            self.prune_archive(prune_today, keep_days=keep_days)

    def prune_archive(self, today: dt.date, keep_days: int = DEFAULT_ARCHIVE_KEEP_DAYS) -> int:
        cutoff = today - dt.timedelta(days=keep_days)
        removed = 0
        date_re = re.compile(r'(20\d\d-\d\d-\d\d)')
        for prefix in ('archive', 'results', 'slots'):
            base = self.root / prefix
            if not base.is_dir():
                continue
            for path in sorted(base.rglob('*')):
                if not path.is_file() or path.is_symlink():
                    continue
                rel = path.relative_to(base).as_posix()
                match = date_re.search(rel)
                if not match:
                    continue
                try:
                    file_date = dt.date.fromisoformat(match.group(1))
                except ValueError:
                    continue
                if file_date < cutoff:
                    path.unlink(missing_ok=True)
                    removed += 1
            for d in sorted(base.rglob('*'), reverse=True):
                if d.is_dir():
                    with contextlib.suppress(OSError):
                        d.rmdir()
        return removed


def _read_checkout_git_headers(repo_dir: Path) -> list[tuple[str, str]]:
    """Read local http.*.extraheader entries (e.g. from actions/checkout) in memory."""
    if not (repo_dir / '.git').exists():
        return []
    proc = subprocess.run(
        ['git', 'config', '--local', '--get-regexp', r'^http\..*\.extraheader$'],
        cwd=str(repo_dir),
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return []
    pairs: list[tuple[str, str]] = []
    for line in proc.stdout.splitlines():
        parts = line.split(' ', 1)
        if len(parts) == 2 and parts[0] and parts[1]:
            pairs.append((parts[0], parts[1]))
    return pairs


class GitBranchStateStore(LocalStateStore):
    """Persist state, atomic slot locks, and archives on a dedicated orphan Git branch.

    Uses `git push` non-fast-forward conflict detection on `slots/<slot>.json` to
    provide compare-and-swap slot locking across concurrent GitHub Actions jobs.
    """

    def __init__(
        self,
        remote_url: str,
        branch: str = 'state',
        workdir: Path | str | None = None,
        author_name: str = 'github-actions[bot]',
        author_email: str = '41898282+github-actions[bot]@users.noreply.github.com',
        extra_env: dict[str, str] | None = None,
        auth_source_repo: Path | None = None,
    ):
        self.remote_url = remote_url
        self.branch = branch
        self.author_name = author_name
        self.author_email = author_email
        self.extra_env = dict(extra_env or {})
        self._git_headers = _read_checkout_git_headers(auth_source_repo) if auth_source_repo else []
        self._tempdir = None
        if workdir is None:
            self._tempdir = tempfile.TemporaryDirectory(prefix='trendradar-state-')
            workdir = Path(self._tempdir.name)
        super().__init__(workdir)
        self._initialized = False

    def close(self) -> None:
        if self._tempdir is not None:
            self._tempdir.cleanup()
            self._tempdir = None

    def _git(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        env = dict(os.environ)
        # Belt-and-suspenders: ensure secrets are never exposed to git subprocesses.
        for k in ('TR_BARK1', 'TR_BARK2', 'TR_DEEPSEEK', 'TR_FRED'):
            env.pop(k, None)
        env['GIT_TERMINAL_PROMPT'] = '0'
        if self._git_headers:
            base_count = int(env.get('GIT_CONFIG_COUNT', '0') or '0')
            for idx, (k, v) in enumerate(self._git_headers):
                env[f'GIT_CONFIG_KEY_{base_count + idx}'] = k
                env[f'GIT_CONFIG_VALUE_{base_count + idx}'] = v
            env['GIT_CONFIG_COUNT'] = str(base_count + len(self._git_headers))
        env.update(self.extra_env)
        proc = subprocess.run(
            ['git', *args],
            cwd=str(self.root),
            capture_output=True,
            text=True,
            env=env,
        )
        if check and proc.returncode != 0:
            raise RuntimeError('git sync failed')
        return proc

    def _remote_branch_exists(self) -> bool:
        proc = self._git('ls-remote', '--heads', 'origin', self.branch, check=False)
        if proc.returncode != 0:
            raise RuntimeError('git sync failed')
        return bool(proc.stdout.strip())

    def _clear_working_tree(self) -> None:
        for child in self.root.iterdir():
            if child.name == '.git':
                continue
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child)
            else:
                child.unlink(missing_ok=True)

    def sync(self) -> None:
        if not self._initialized:
            if not (self.root / '.git').exists():
                self._git('init', '-b', self.branch)
                self._git('remote', 'add', 'origin', self.remote_url)
            self._git('config', 'user.name', self.author_name)
            self._git('config', 'user.email', self.author_email)
            self._initialized = True

        if self._remote_branch_exists():
            self._git('fetch', '--depth=1', 'origin', self.branch)
            self._git('checkout', '-B', self.branch, 'FETCH_HEAD')
            self._git('clean', '-fd')
        else:
            self._clear_working_tree()
            has_head = self._git('rev-parse', '--verify', 'HEAD', check=False).returncode == 0
            if has_head:
                self._git('checkout', '--orphan', self.branch)
                self._git('rm', '-rf', '--ignore-unmatch', '.')
                self._clear_working_tree()

    def _commit_and_push(self, message: str) -> bool:
        self._git('add', '-A')
        status = self._git('status', '--porcelain').stdout.strip()
        if not status:
            return True
        self._git('commit', '-m', message)
        push = self._git('push', 'origin', f'HEAD:refs/heads/{self.branch}', check=False)
        return push.returncode == 0

    def claim_slot(self, slot: str, body: bytes) -> bool:
        lock_name = 'slots/' + slot + '.json'
        for attempt in range(3):
            self.sync()
            if self.get(lock_name, optional=True) is not None:
                return False
            if not self.put(lock_name, body, create=True):
                return False
            if self._commit_and_push(f'trendradar: lock slot {slot}'):
                return True
            self.sync()
            if self.get(lock_name, optional=True) is not None:
                return False
            if attempt == 2:
                raise RuntimeError('lock push failed')
        raise RuntimeError('lock push failed')

    def flush(
        self,
        message: str,
        *,
        pending_state: dict | None = None,
        pending_files: dict[str, bytes] | None = None,
        preserve_remote_active: bool = False,
        prune_today: dt.date | None = None,
        keep_days: int = DEFAULT_ARCHIVE_KEEP_DAYS,
    ) -> None:
        files = dict(pending_files or {})
        for attempt in range(3):
            if attempt > 0:
                self.sync()
            for name, content in files.items():
                self.put(name, content)
            if pending_state is not None:
                remote_raw = self.get(STATE, optional=True)
                if remote_raw is not None:
                    remote_state = validate_state(json.loads(remote_raw))
                    active_flag = remote_state['active'] if preserve_remote_active else pending_state['active']
                    merged = merge_states(remote_state, pending_state, prefer_active=active_flag)
                else:
                    merged = validate_state(pending_state)
                self.put(STATE, encode(merged))
            if prune_today is not None:
                self.prune_archive(prune_today, keep_days=keep_days)
            if self._commit_and_push(message):
                return
        raise RuntimeError('state push failed')


def _configure_runtime_labels() -> None:
    """Patch network/platform labels for GitHub Actions without modifying app/markets.py."""
    m._tr_net_info.update({
        'mode': 'github-actions',
        'detail': os.environ.get('TR_NET_DETAIL', 'GitHub Actions 公网出口'),
    })
    if not getattr(m, '_gha_patched', False):
        orig_packetize = m.packetize

        def _patched_packetize(*args, **kwargs):
            packets = orig_packetize(*args, **kwargs)
            updated = []
            for title, body in packets:
                if '代理与信源' in title:
                    body = body.replace('运行平台：Google Cloud Run Jobs', '运行平台：GitHub Actions')
                    body = body.replace('连接方式：云端直连', '连接方式：GitHub Actions 直连')
                updated.append((title, body))
            return updated

        orig_deliver = m.deliver_bark

        def _patched_deliver(targets, packets, report=None, path=None):
            patched = [
                (
                    t,
                    b.replace('请查看 Google Cloud Run 执行日志。', '请查看 GitHub Actions 运行日志。')
                    if t == '金融简报 · 任务异常' else b,
                )
                for t, b in packets
            ]
            return orig_deliver(targets, patched, report=report, path=path)

        m.packetize = _patched_packetize
        m.deliver_bark = _patched_deliver
        m._gha_patched = True


@contextlib.contextmanager
def _isolated_workdir():
    with tempfile.TemporaryDirectory(prefix='trendradar-gha-run-') as td:
        workdir = Path(td)
        (workdir / 'config').symlink_to(APP_DIR / 'config', target_is_directory=True)
        with contextlib.chdir(workdir):
            yield workdir


def _ensure_state_initialized(store: LocalStateStore) -> dict:
    raw = store.get(STATE, optional=True)
    if raw is None:
        return {'schema': 1, 'active': False, CACHE[0]: {}, CACHE[1]: {}}
    return validate_state(json.loads(raw))


def verify(store: LocalStateStore) -> int:
    _configure_runtime_labels()
    store.sync()
    targets = m.bark_targets()
    key = m.read_private(m.ai_keyfile)
    m.read_private(m.fred_keyfile)

    probe = os.urandom(24)
    store.put('checks/storage.bin', probe)
    require(store.get('checks/storage.bin') == probe, 'storage roundtrip')
    print('Storage OK. Checking FRED, news and AI.', flush=True)

    with _isolated_workdir():
        rows, st = m._tr_fred_api_fetch('PAYEMS')
        require(rows and st == 'ok', 'FRED API ' + st)

        audit = m.collect()
        require(audit['items'] and audit['coverage'], 'no usable market channels')

        sample = dict(rows[0], topic='美国宏观')
        with m.quiet():
            ai = m.make_ai(key, 1)
        notes = m.partition(ai.client, [sample], m.review, 1)
        require(len(notes) == 1 and notes[0].get('path'), 'DeepSeek')

    stamp = m.stamp().isoformat(timespec='seconds')
    count = len(audit['coverage'])
    text = (
        f'GitHub Actions 连通性验证 · {stamp}\n'
        'GitHub Actions 公网出口，FRED 和 DeepSeek 已响应。\n'
        f"覆盖 {count}/11 类，切换 {len(audit['switched'])} 个通道，缺失 {len(audit['gaps'])} 个通道。\n"
        '本消息只用于验证，未切换定时任务。'
    )
    sent = {
        name: bool(m._send_bark(url, text, 'TrendRadar · GitHub Actions 验证').get('success'))
        for name, url in targets.items()
    }
    run_id = os.environ.get('GITHUB_RUN_EXECUTION') or ('gha-verify-' + m.stamp().strftime('%Y%m%dT%H%M%S'))
    receipt = dict(
        time=stamp,
        version=m.VERSION,
        coverage=audit['coverage'],
        switched=audit['switched'],
        gaps=audit['gaps'],
        bark=sent,
        execution=run_id,
    )
    store.flush(
        f'trendradar: verify {stamp}',
        pending_files={'checks/latest.json': encode(receipt), 'checks/storage.bin': probe},
    )
    require(len(sent) == 2 and all(sent.values()), 'Bark')
    print(f'VERIFIED {stamp} coverage {count}/11 accepted 2/2', flush=True)
    return 0


def _execute_slot(
    store: LocalStateStore,
    now: dt.datetime,
    *,
    slot: str,
    date_str: str,
    schedule_label: str,
    delay_seconds: int,
    window_minutes: int | None,
    keep_days: int | None,
    update_last_slot: bool,
) -> int:
    run_id = os.environ.get('GITHUB_RUN_EXECUTION') or ('gha-' + now.strftime('%Y%m%dT%H%M%S'))
    lock_payload = encode({
        'execution': run_id,
        'schedule': schedule_label,
        'delay_seconds': delay_seconds,
        'window_minutes': window_minutes,
        'time': now.isoformat(),
    })
    if not store.claim_slot(slot, lock_payload):
        print('Duplicate slot skipped', slot)
        return 0

    raw_state = store.get(STATE, optional=True)
    initial = validate_state(json.loads(raw_state)) if raw_state is not None else _ensure_state_initialized(store)
    if update_last_slot and initial['active'] is not True:
        print('GitHub Actions schedule was disarmed before execution')
        return 0

    retention_days = parse_keep_days(keep_days)

    with _isolated_workdir():
        m.folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        for name in CACHE:
            data = initial[name]
            require(isinstance(data, dict), 'state file')
            (m.folder / name).write_bytes(encode(data))

        db = Path('output') / 'news' / (date_str + '.db')
        db_object = 'archive/' + db.relative_to(Path('output')).as_posix()
        previous = store.get(db_object, optional=True)
        if previous is not None:
            db.parent.mkdir(parents=True, exist_ok=True)
            db.write_bytes(previous)

        def save_report(path: Path) -> None:
            store.flush(
                f'trendradar: pre-send report {slot}',
                pending_files={'archive/ai-bark/' + path.name: path.read_bytes()},
            )

        result = 4
        try:
            result = m.run(before_send=save_report)
        finally:
            new_caches = {name: json.loads((m.folder / name).read_bytes()) for name in CACHE}
            updated_state = dict(new_caches, schema=1, active=initial['active'])
            if update_last_slot:
                updated_state['last_slot'] = slot
            elif initial.get('last_slot'):
                updated_state['last_slot'] = initial['last_slot']
            pending_files: dict[str, bytes] = {}
            out_dir = Path('output')
            if out_dir.exists():
                for path in sorted(out_dir.rglob('*')):
                    if path.is_file() and not path.is_symlink() and path.suffix in ('.json', '.html', '.txt', '.db', '.cache'):
                        if path.name not in CACHE:
                            pending_files['archive/' + path.relative_to(out_dir).as_posix()] = path.read_bytes()
            pending_files['results/' + slot + '.json'] = encode(dict(
                execution=run_id,
                code=result,
                slot=slot,
                schedule=schedule_label,
                delay_seconds=delay_seconds,
                window_minutes=window_minutes,
                time=m.stamp().isoformat(),
            ))
            store.flush(
                f'trendradar: finish slot {slot} (code={result})',
                pending_state=updated_state,
                pending_files=pending_files,
                preserve_remote_active=True,
                prune_today=now.astimezone(m.zone).date(),
                keep_days=retention_days,
            )
    return result


def scheduled(
    store: LocalStateStore,
    now: dt.datetime,
    *,
    schedule_expr: str | None = None,
    window_minutes: int | None = None,
    keep_days: int | None = None,
) -> int:
    _configure_runtime_labels()
    slot_info = resolve_slot(now, schedule_expr=schedule_expr, window_minutes=window_minutes)
    if slot_info is None:
        now_cst = now.replace(tzinfo=m.zone) if now.tzinfo is None else now.astimezone(m.zone)
        win = parse_window_minutes(window_minutes)
        print(
            f'Skipped outside scheduled window '
            f'(beijing={now_cst.isoformat(timespec="seconds")}, '
            f'schedule={(schedule_expr or "manual").strip() or "manual"}, '
            f'window_minutes={win})'
        )
        return 0

    store.sync()
    raw_state = store.get(STATE, optional=True)
    if raw_state is None:
        print('GitHub Actions schedule is not initialized')
        return 0
    initial = validate_state(json.loads(raw_state))
    if initial['active'] is not True:
        print('GitHub Actions schedule is not armed')
        return 0

    return _execute_slot(
        store,
        now,
        slot=slot_info['slot'],
        date_str=slot_info['date'],
        schedule_label=slot_info['schedule'],
        delay_seconds=slot_info['delay_seconds'],
        window_minutes=slot_info['window_minutes'],
        keep_days=keep_days,
        update_last_slot=True,
    )


def run_now(
    store: LocalStateStore,
    now: dt.datetime,
    *,
    keep_days: int | None = None,
) -> int:
    """Execute one full brief immediately in an isolated manual slot.

    Does not touch official 08/20 slot locks or last_slot, while still reading
    and updating the 24h dedup cache and daily SQLite archive so the next
    scheduled slot only sends incremental new events.
    """
    _configure_runtime_labels()
    if now.tzinfo is None:
        now = now.replace(tzinfo=m.zone)
    else:
        now = now.astimezone(m.zone)
    store.sync()
    date_str = now.strftime('%Y-%m-%d')
    slot = f'{date_str}/manual-{now:%H%M%S}'
    return _execute_slot(
        store,
        now,
        slot=slot,
        date_str=date_str,
        schedule_label='manual-run-now',
        delay_seconds=0,
        window_minutes=None,
        keep_days=keep_days,
        update_last_slot=False,
    )


def set_active(store: LocalStateStore, active: bool, import_dir: Path | None = None) -> int:
    store.sync()
    state = _ensure_state_initialized(store)
    if import_dir is not None:
        for name in CACHE:
            src = import_dir / name
            if src.is_file():
                imported = json.loads(src.read_bytes())
                if name == CACHE[0]:
                    for k, v in imported.items():
                        state[name][k] = max(v, state[name].get(k, 0))
                else:
                    state[name].update(imported)
    state['active'] = active
    validate_state(state)
    store.flush(f'trendradar: set active={active}', pending_state=state)
    print(f'State updated: active={active}, news_hashes={len(state[CACHE[0]])}, fred_series={len(state[CACHE[1]])}')
    return 0


def status(store: LocalStateStore) -> int:
    store.sync()
    raw = store.get(STATE, optional=True)
    state = validate_state(json.loads(raw)) if raw is not None else None
    check_raw = store.get('checks/latest.json', optional=True)
    check = json.loads(check_raw) if check_raw is not None else None
    results_dir = store.root / 'results'
    recent_results = []
    if results_dir.is_dir():
        for f in sorted(results_dir.rglob('*.json'))[-5:]:
            recent_results.append({
                'slot': f.relative_to(results_dir).with_suffix('').as_posix(),
                **json.loads(f.read_bytes()),
            })
    summary = {
        'store_dir': str(store.root),
        'window_minutes': parse_window_minutes(os.environ.get('TR_SLOT_WINDOW_MINUTES')),
        'archive_keep_days': parse_keep_days(os.environ.get('TR_ARCHIVE_KEEP_DAYS')),
        'state': {
            'active': state['active'],
            'last_slot': state.get('last_slot'),
            'news_hashes': len(state[CACHE[0]]),
            'fred_series': sorted(state[CACHE[1]].keys()),
        } if state else None,
        'latest_verify': check,
        'recent_results': recent_results,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def build_store_from_env() -> LocalStateStore:
    state_dir = os.environ.get('TR_STATE_DIR', '').strip()
    if state_dir:
        return LocalStateStore(state_dir)
    remote = os.environ.get('TR_STATE_REMOTE', '').strip()
    if not remote:
        proc = subprocess.run(
            ['git', 'remote', 'get-url', 'origin'],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
        )
        require(proc.returncode == 0 and proc.stdout.strip(), 'git sync failed')
        remote = proc.stdout.strip()
    branch = os.environ.get('TR_STATE_BRANCH', 'state').strip() or 'state'
    return GitBranchStateStore(remote_url=remote, branch=branch, auth_source_repo=ROOT)


def main(args: list[str]) -> int:
    os.umask(0o077)
    if not args:
        raise ValueError('Usage: gha_runner.py [check-manifest|verify|scheduled|run-now|arm|disarm|status]')
    cmd = args[0]
    if cmd == 'check-manifest':
        count = validate_manifest(ROOT)
        print(f'Manifest OK: {count} files verified.')
        return 0

    store = build_store_from_env()
    try:
        if cmd == 'verify':
            return verify(store)
        if cmd == 'scheduled':
            return scheduled(
                store,
                m.stamp(),
                schedule_expr=os.environ.get('TR_SCHEDULE'),
                window_minutes=parse_window_minutes(os.environ.get('TR_SLOT_WINDOW_MINUTES')),
                keep_days=parse_keep_days(os.environ.get('TR_ARCHIVE_KEEP_DAYS')),
            )
        if cmd == 'run-now':
            return run_now(
                store,
                m.stamp(),
                keep_days=parse_keep_days(os.environ.get('TR_ARCHIVE_KEEP_DAYS')),
            )
        if cmd == 'arm':
            import_dir = Path(args[1]) if len(args) > 1 else None
            return set_active(store, True, import_dir=import_dir)
        if cmd == 'disarm':
            return set_active(store, False)
        if cmd == 'status':
            return status(store)
        raise ValueError('Unknown command: ' + cmd)
    finally:
        if isinstance(store, GitBranchStateStore):
            store.close()


if __name__ == '__main__':
    try:
        sys.exit(main(sys.argv[1:]))
    except Exception as exc:
        error = str(exc) if type(exc) is RuntimeError and SAFE_ERROR_RE.fullmatch(str(exc)) else ''
        print('GitHub Actions job failed', type(exc).__name__, error, file=sys.stderr)
        sys.exit(4)
