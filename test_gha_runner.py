"""Comprehensive offline simulation tests for GitHub Actions TrendRadar runner.

Strictly offline:
- Blocks socket.socket.connect (zero external network access).
- Uses real local bare Git repositories under TemporaryDirectory for state/lock
  persistence and concurrency race tests (no GitHub API calls or pushes).
- Uses mocked AI/FRED/collect/Bark providers and synthetic RFC-2606 .invalid URLs.
"""
from __future__ import annotations

import collections
import contextlib
import datetime as dt
import io
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'app'))
os.environ['LITELLM_LOCAL_MODEL_COST_MAP'] = 'True'

import gha_runner as gha  # noqa: E402
from trendradar.ai.client import AIClient  # noqa: E402

m = gha.m
DUMMY = {
    m.keyfile: 'https://push.invalid/sampleOne',
    m.second_keyfile: 'https://push.invalid/sampleTwo',
    m.ai_keyfile: 'offline-deepseek',
    m.fred_keyfile: 'offline-fred',
}
MORNING = dt.datetime(2026, 12, 23, 8, 0, 10, tzinfo=m.zone)
EVENING = dt.datetime(2026, 12, 23, 20, 5, 0, tzinfo=m.zone)


def make_item(idx: int, prefix: str = '离线测试公司第', topic: str = '美股') -> dict:
    return dict(
        platform_id='demo',
        platform_name='样本',
        ranks=[idx + 1],
        fixed=topic,
        title=f'{prefix}{idx}号金融快讯',
        url=f'https://feed.invalid/{idx}',
    )


def make_audit(items: list[dict]) -> dict:
    return dict(
        items=items,
        health={},
        routes={},
        coverage=['美股'],
        backup_coverage=[],
        switched={},
        gaps=[],
    )


def fake_ai(self, messages, **kw):
    text = messages[-1]['content']
    if '字数上限' in messages[0]['content']:
        return json.dumps({k: '用于离线核对的综合分析。' for k in json.loads(text)})
    if not text.startswith('['):
        return json.dumps(dict(core_trends='模拟综合分析。', signals='模拟'))
    return json.dumps(dict(notes=[
        dict(
            id=x[0],
            importance=7,
            tone='中性',
            asset='测试行业',
            horizon='短期',
            path='模拟点评。',
            risk='模拟风险',
        )
        for x in json.loads(text)
    ]))


def init_bare_remote(path: Path) -> str:
    subprocess.run(['git', 'init', '--bare', str(path)], check=True, capture_output=True, text=True)
    return str(path)


def read_remote_file(bare_remote: str, branch: str, relpath: str) -> bytes | None:
    proc = subprocess.run(
        ['git', '--git-dir', bare_remote, 'show', f'{branch}:{relpath}'],
        capture_output=True,
    )
    if proc.returncode != 0:
        return None
    return proc.stdout


def list_remote_files(bare_remote: str, branch: str) -> set[str]:
    proc = subprocess.run(
        ['git', '--git-dir', bare_remote, 'ls-tree', '-r', '--name-only', branch],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return set()
    return {line.strip() for line in proc.stdout.splitlines() if line.strip()}


class GitHubActionsRunnerTests(unittest.TestCase):
    def setUp(self):
        self.ctx = contextlib.ExitStack()
        self.addCleanup(self.ctx.close)
        self.sends: dict[str, list[tuple[str, str]]] = collections.defaultdict(list)
        self.send_lock = threading.Lock()
        self.ai_calls = 0

        def send(url, body, title):
            with self.send_lock:
                self.sends[url].append((title, body))
            return {'success': True}

        def counting_ai(ai_self, messages, **kw):
            self.ai_calls += 1
            return fake_ai(ai_self, messages, **kw)

        for obj in (
            patch('socket.socket.connect', side_effect=AssertionError('network disabled')),
            patch.dict(m._credentials, DUMMY, clear=True),
            patch.object(AIClient, 'chat', counting_ai),
            patch('time.sleep'),
            patch.object(m, '_send_bark', side_effect=send),
        ):
            self.ctx.enter_context(obj)
        self.tmp = Path(self.ctx.enter_context(tempfile.TemporaryDirectory(prefix='tr-gha-test-')))
        self.bare = init_bare_remote(self.tmp / 'remote.git')
        self.ctx.enter_context(contextlib.redirect_stdout(io.StringIO()))

    def _new_git_store(self, name: str) -> gha.GitBranchStateStore:
        store = gha.GitBranchStateStore(remote_url=self.bare, branch='state', workdir=self.tmp / name)
        self.addCleanup(store.close)
        return store

    def test_01_manifest_and_workflow_contract(self):
        self.assertEqual(gha.validate_manifest(ROOT), 91)
        wf_path = ROOT / '.github' / 'workflows' / 'trendradar.yml'
        wf = yaml.safe_load(wf_path.read_text(encoding='utf-8'))
        # PyYAML parses unquoted `on:` as boolean True
        triggers = wf.get('on') or wf.get(True)
        self.assertNotIn('schedule', triggers)
        self.assertIn('workflow_dispatch', triggers)
        mode_input = triggers['workflow_dispatch']['inputs']['mode']
        self.assertEqual(mode_input['default'], 'status')
        self.assertEqual(mode_input['options'], ['status', 'verify', 'scheduled', 'run-now', 'arm', 'disarm'])
        self.assertEqual(wf['permissions'], {'contents': 'write'})
        self.assertEqual(wf['concurrency'], {'group': 'trendradar-finance-state', 'cancel-in-progress': False})
        job = wf['jobs']['trendradar']
        self.assertEqual(job['timeout-minutes'], 30)
        self.assertIn("vars.TR_SLOT_WINDOW_MINUTES || '60'", job['env']['TR_SLOT_WINDOW_MINUTES'])

        secret_steps = [s for s in job['steps'] if 'env' in s and any('secrets.' in str(v) for v in s['env'].values())]
        self.assertEqual(len(secret_steps), 1)
        self.assertEqual(
            set(secret_steps[0]['env'].keys()),
            {'TR_DEEPSEEK', 'TR_FRED', 'TR_BARK1', 'TR_BARK2'},
        )
        self.assertIn("== 'verify'", secret_steps[0]['if'])
        self.assertIn("== 'scheduled'", secret_steps[0]['if'])
        self.assertIn("== 'run-now'", secret_steps[0]['if'])

    def test_02_cron_slots_and_configurable_delay_window(self):
        # Default 60m window matches original 08:00..08:59 and 20:00..20:59
        self.assertEqual(gha.parse_window_minutes(None), 60)
        self.assertEqual(gha.parse_window_minutes(''), 60)

        # Morning primary (3 0 * * *) & backup (37 0 * * *) crons both map to canonical 08 slot
        r_on = gha.resolve_slot(dt.datetime(2026, 12, 23, 8, 3, 0, tzinfo=m.zone), '3 0 * * *')
        self.assertEqual(r_on['slot'], '2026-12-23/08')
        self.assertEqual(r_on['delay_seconds'], 180)

        r_bak = gha.resolve_slot(dt.datetime(2026, 12, 23, 8, 37, 5, tzinfo=m.zone), '37 0 * * *')
        self.assertEqual(r_bak['slot'], '2026-12-23/08')

        r_edge = gha.resolve_slot(dt.datetime(2026, 12, 23, 8, 59, 59, tzinfo=m.zone), '3 0 * * *')
        self.assertEqual(r_edge['slot'], '2026-12-23/08')
        self.assertEqual(r_edge['delay_seconds'], 3599)

        # Delayed 60m (09:00:00) and 231m (11:51:45): rejected at 60m/120m, accepted at 239m
        t_900 = dt.datetime(2026, 12, 23, 9, 0, 0, tzinfo=m.zone)
        t_915 = dt.datetime(2026, 12, 23, 9, 15, 0, tzinfo=m.zone)
        t_1151 = dt.datetime(2026, 12, 23, 11, 51, 45, tzinfo=m.zone)
        self.assertIsNone(gha.resolve_slot(t_900, '3 0 * * *', window_minutes=60))
        self.assertIsNone(gha.resolve_slot(t_915, '3 0 * * *', window_minutes=60))
        self.assertIsNone(gha.resolve_slot(t_1151, '3 0 * * *', window_minutes=120))
        r_del = gha.resolve_slot(t_915, '3 0 * * *', window_minutes=120)
        self.assertEqual(r_del['slot'], '2026-12-23/08')
        self.assertEqual(r_del['delay_seconds'], 4500)
        self.assertEqual(gha.resolve_slot(t_1151, '37 0 * * *', window_minutes=239)['slot'], '2026-12-23/08')

        # Evening primary (3 12 * * *) & backup (37 12 * * *) map to distinct 20 slot
        t_2003 = dt.datetime(2026, 12, 23, 20, 3, 15, tzinfo=m.zone)
        t_2037 = dt.datetime(2026, 12, 23, 20, 37, 0, tzinfo=m.zone)
        t_2130 = dt.datetime(2026, 12, 23, 21, 30, 0, tzinfo=m.zone)
        self.assertEqual(gha.resolve_slot(t_2003, '3 12 * * *')['slot'], '2026-12-23/20')
        self.assertEqual(gha.resolve_slot(t_2037, '37 12 * * *')['slot'], '2026-12-23/20')
        self.assertIsNone(gha.resolve_slot(t_2130, '3 12 * * *', window_minutes=60))
        self.assertEqual(gha.resolve_slot(t_2130, '3 12 * * *', window_minutes=120)['slot'], '2026-12-23/20')

        # Cross-cron mismatch must be rejected
        self.assertIsNone(gha.resolve_slot(t_2003, '3 0 * * *', window_minutes=239))
        self.assertIsNone(gha.resolve_slot(t_2003, '37 0 * * *', window_minutes=239))
        self.assertIsNone(gha.resolve_slot(MORNING, '3 12 * * *', window_minutes=239))
        self.assertIsNone(gha.resolve_slot(MORNING, '37 12 * * *', window_minutes=239))

        # Early trigger rejected
        self.assertIsNone(gha.resolve_slot(dt.datetime(2026, 12, 23, 7, 59, 59, tzinfo=m.zone), '3 0 * * *'))
        self.assertIsNone(gha.resolve_slot(dt.datetime(2026, 12, 23, 19, 59, 59, tzinfo=m.zone), '3 12 * * *'))

        # Invalid window / cron expressions fail fast
        for bad in ('0', '-5', '240', 'abc'):
            with self.assertRaises(RuntimeError):
                gha.parse_window_minutes(bad)
        with self.assertRaises(RuntimeError):
            gha.resolve_slot(MORNING, '0 3 * * *')

    def test_03_morning_and_evening_slots_git_persistence(self):
        # Runner 1 arms state on fresh orphan branch
        gha.set_active(self._new_git_store('arm'), True)
        morning_items = [make_item(i, '早盘测试第') for i in range(12)]
        evening_items = morning_items + [make_item(i, '晚盘新增第') for i in range(12, 15)]

        # Runner 2 executes morning 08:00 slot
        with patch.object(m, 'collect', side_effect=lambda: make_audit(morning_items)), \
             patch.object(m, 'stamp', return_value=MORNING):
            code_am = gha.scheduled(
                self._new_git_store('run-am'),
                MORNING,
                schedule_expr='0 0 * * *',
                window_minutes=60,
            )
        self.assertEqual(code_am, 0)
        p1, p2 = self.sends[DUMMY[m.keyfile]], self.sends[DUMMY[m.second_keyfile]]
        self.assertEqual(p1, p2)
        self.assertTrue(any('全球金融早报' in t for t, _ in p1))
        self.assertIn('运行平台：GitHub Actions', p1[-1][1])
        self.assertNotIn('Google Cloud Run Jobs', p1[-1][1])
        am_packet_count = len(p1)

        # Inspect persisted morning artifacts on bare remote
        state_am = gha.validate_state(json.loads(read_remote_file(self.bare, 'state', gha.STATE)))
        self.assertEqual(state_am['last_slot'], '2026-12-23/08')
        self.assertEqual(len(state_am[gha.CACHE[0]]), 12)
        self.assertIsNotNone(read_remote_file(self.bare, 'state', 'slots/2026-12-23/08.json'))
        self.assertIsNotNone(read_remote_file(self.bare, 'state', 'archive/news/2026-12-23.db'))

        # Runner 3 executes evening 20:00 slot on completely fresh checkout
        with patch.object(m, 'collect', side_effect=lambda: make_audit(evening_items)), \
             patch.object(m, 'stamp', return_value=EVENING):
            code_pm = gha.scheduled(
                self._new_git_store('run-pm'),
                EVENING,
                schedule_expr='0 12 * * *',
                window_minutes=60,
            )
        self.assertEqual(code_pm, 0)
        p1_after = self.sends[DUMMY[m.keyfile]]
        pm_packets = p1_after[am_packet_count:]
        self.assertTrue(pm_packets)
        self.assertTrue(any('全球金融晚报' in t for t, _ in pm_packets))

        # Verify both slots exist and SQLite DB accumulated both morning & evening records
        state_pm = gha.validate_state(json.loads(read_remote_file(self.bare, 'state', gha.STATE)))
        self.assertEqual(state_pm['last_slot'], '2026-12-23/20')
        self.assertEqual(len(state_pm[gha.CACHE[0]]), 15)
        self.assertIsNotNone(read_remote_file(self.bare, 'state', 'slots/2026-12-23/08.json'))
        self.assertIsNotNone(read_remote_file(self.bare, 'state', 'slots/2026-12-23/20.json'))

        db_bytes = read_remote_file(self.bare, 'state', 'archive/news/2026-12-23.db')
        db_copy = self.tmp / 'check.db'
        db_copy.write_bytes(db_bytes)
        with contextlib.closing(sqlite3.connect(db_copy)) as con:
            news_cnt = con.execute('SELECT COUNT(*) FROM news_items').fetchone()[0]
            crawl_times = {r[0] for r in con.execute('SELECT DISTINCT crawl_time FROM rank_history')}
        self.assertEqual(news_cnt, 15)
        self.assertEqual(crawl_times, {'08-00', '20-05'})

    def test_04_delayed_trigger_default_vs_configured_window(self):
        gha.set_active(self._new_git_store('arm'), True)
        delayed_now = dt.datetime(2026, 12, 23, 9, 20, 0, tzinfo=m.zone)  # +80m delay
        items = [make_item(i, '延迟窗口测试第') for i in range(6)]

        # Default 60m window skips +80m delayed morning trigger
        with patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=delayed_now):
            code_skip = gha.scheduled(
                self._new_git_store('delay-default'),
                delayed_now,
                schedule_expr='0 0 * * *',
                window_minutes=60,
            )
        self.assertEqual(code_skip, 0)
        self.assertFalse(self.sends)
        self.assertIsNone(read_remote_file(self.bare, 'state', 'slots/2026-12-23/08.json'))

        # Configured 120m window accepts +80m delay and maps to canonical slot 2026-12-23/08 (早报)
        with patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=delayed_now):
            code_ok = gha.scheduled(
                self._new_git_store('delay-120'),
                delayed_now,
                schedule_expr='0 0 * * *',
                window_minutes=120,
            )
        self.assertEqual(code_ok, 0)
        self.assertTrue(any('全球金融早报' in t for t, _ in self.sends[DUMMY[m.keyfile]]))
        res = json.loads(read_remote_file(self.bare, 'state', 'results/2026-12-23/08.json'))
        self.assertEqual(res['slot'], '2026-12-23/08')
        self.assertEqual(res['delay_seconds'], 4800)
        self.assertEqual(res['window_minutes'], 120)

        # Second delayed trigger at 09:40 inside same 120m window is blocked by slot lock
        sent_before = len(self.sends[DUMMY[m.keyfile]])
        later = dt.datetime(2026, 12, 23, 9, 40, 0, tzinfo=m.zone)
        with patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=later):
            self.assertEqual(
                gha.scheduled(
                    self._new_git_store('delay-dup'),
                    later,
                    schedule_expr='0 0 * * *',
                    window_minutes=120,
                ),
                0,
            )
        self.assertEqual(len(self.sends[DUMMY[m.keyfile]]), sent_before)

    def test_05_duplicate_slot_skipped(self):
        gha.set_active(self._new_git_store('arm'), True)
        items = [make_item(i, '防重测试第') for i in range(6)]
        t_primary = MORNING.replace(minute=3)
        with patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=t_primary):
            self.assertEqual(gha.scheduled(self._new_git_store('r1'), t_primary, schedule_expr='3 0 * * *'), 0)
            sent_first = len(self.sends[DUMMY[m.keyfile]])
            ai_first = self.ai_calls
            # Backup cron (37 0 * * *) AND manual workflow_dispatch inside same slot both skip
            self.assertEqual(gha.scheduled(self._new_git_store('r2'), MORNING.replace(minute=37), schedule_expr='37 0 * * *'), 0)
            self.assertEqual(gha.scheduled(self._new_git_store('r3'), MORNING.replace(minute=45), schedule_expr=''), 0)
        self.assertEqual(len(self.sends[DUMMY[m.keyfile]]), sent_first)
        self.assertEqual(self.ai_calls, ai_first)

    def test_06_concurrent_slot_race_git_cas(self):
        gha.set_active(self._new_git_store('arm'), True)
        barrier = threading.Barrier(2, timeout=10)
        items = [make_item(i, '并发抢锁测试第') for i in range(6)]
        orig_commit_push = gha.GitBranchStateStore._commit_and_push
        lock_barrier_hit = threading.Event()

        def synced_commit_push(store_self, message):
            if message.startswith('trendradar: lock slot ') and not lock_barrier_hit.is_set():
                try:
                    barrier.wait()
                except threading.BrokenBarrierError:
                    pass
                finally:
                    lock_barrier_hit.set()
            return orig_commit_push(store_self, message)

        results = []
        run_calls = []

        def worker(idx: int):
            store = self._new_git_store(f'race-{idx}')
            code = gha.scheduled(store, MORNING, schedule_expr='0 0 * * *')
            results.append((idx, code))

        orig_run = m.run

        def wrapped_run(**kw):
            run_calls.append(threading.current_thread().name)
            return orig_run(**kw)

        with patch.object(gha.GitBranchStateStore, '_commit_and_push', synced_commit_push), \
             patch.object(m, 'run', side_effect=wrapped_run), \
             patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=MORNING):
            t1 = threading.Thread(target=worker, args=(1,), name='runner-1')
            t2 = threading.Thread(target=worker, args=(2,), name='runner-2')
            t1.start()
            t2.start()
            t1.join(timeout=30)
            t2.join(timeout=30)

        self.assertEqual(len(results), 2)
        self.assertEqual([c for _, c in results], [0, 0])
        # Exactly ONE concurrent runner executed m.run(); the loser aborted cleanly on CAS conflict
        self.assertEqual(len(run_calls), 1)
        self.assertEqual(len(self.sends[DUMMY[m.keyfile]]), len(self.sends[DUMMY[m.second_keyfile]]))
        self.assertGreater(len(self.sends[DUMMY[m.keyfile]]), 0)

    def test_07_midflight_disarm_preserved_on_flush(self):
        gha.set_active(self._new_git_store('arm'), True)
        items = [make_item(i, '中途停用测试第') for i in range(6)]
        orig_flush = gha.GitBranchStateStore.flush
        disarmed_midflight = False

        def disarm_during_presend(store_self, message, **kw):
            nonlocal disarmed_midflight
            orig_flush(store_self, message, **kw)
            if message.startswith('trendradar: pre-send report') and not disarmed_midflight:
                disarmed_midflight = True
                # Another operator disarms the schedule while delivery is still running
                gha.set_active(self._new_git_store('operator-disarm'), False)

        with patch.object(gha.GitBranchStateStore, 'flush', disarm_during_presend), \
             patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=MORNING):
            code = gha.scheduled(self._new_git_store('in-flight'), MORNING, schedule_expr='0 0 * * *')

        self.assertEqual(code, 0)
        final_state = gha.validate_state(json.loads(read_remote_file(self.bare, 'state', gha.STATE)))
        # Operator disarm is preserved AND newly sent hashes are retained!
        self.assertFalse(final_state['active'])
        self.assertEqual(len(final_state[gha.CACHE[0]]), 6)

    def test_08_failure_modes_and_partial_delivery(self):
        items = [make_item(i, '故障测试第') for i in range(6)]

        # 8a: Partial Bark failure (primary OK, secondary down) -> code 3, cache updated, lock kept
        bare_a = init_bare_remote(self.tmp / 'fail-a.git')
        gha.set_active(gha.GitBranchStateStore(bare_a, workdir=self.tmp / 'a-arm'), True)
        with patch.object(m, '_send_bark', side_effect=lambda u, b, t: {'success': u.endswith('One')}), \
             patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=MORNING):
            code_a = gha.scheduled(
                gha.GitBranchStateStore(bare_a, workdir=self.tmp / 'a-run'),
                MORNING,
                schedule_expr='0 0 * * *',
            )
        self.assertEqual(code_a, 3)
        self.assertEqual(json.loads(read_remote_file(bare_a, 'state', 'results/2026-12-23/08.json'))['code'], 3)
        self.assertEqual(len(json.loads(read_remote_file(bare_a, 'state', gha.STATE))[gha.CACHE[0]]), 6)
        self.assertIsNotNone(read_remote_file(bare_a, 'state', 'slots/2026-12-23/08.json'))

        # 8b: Both Bark targets down -> code 3, cache NOT updated, lock kept so no automatic storm
        bare_b = init_bare_remote(self.tmp / 'fail-b.git')
        gha.set_active(gha.GitBranchStateStore(bare_b, workdir=self.tmp / 'b-arm'), True)
        with patch.object(m, '_send_bark', side_effect=lambda u, b, t: {'success': False}), \
             patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=MORNING):
            code_b = gha.scheduled(
                gha.GitBranchStateStore(bare_b, workdir=self.tmp / 'b-run'),
                MORNING,
                schedule_expr='0 0 * * *',
            )
        self.assertEqual(code_b, 3)
        self.assertEqual(len(json.loads(read_remote_file(bare_b, 'state', gha.STATE))[gha.CACHE[0]]), 0)
        self.assertIsNotNone(read_remote_file(bare_b, 'state', 'slots/2026-12-23/08.json'))

        # 8c: Pipeline failure (AI error) -> code 1, error Bark mentions GitHub Actions (not Cloud Run)
        bare_c = init_bare_remote(self.tmp / 'fail-c.git')
        gha.set_active(gha.GitBranchStateStore(bare_c, workdir=self.tmp / 'c-arm'), True)
        err_sends = []
        with patch.object(AIClient, 'chat', side_effect=RuntimeError('simulated provider down')), \
             patch.object(m, '_send_bark', side_effect=lambda u, b, t: (err_sends.append((t, b)), {'success': True})[1]), \
             patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=MORNING), \
             contextlib.redirect_stderr(io.StringIO()):
            code_c = gha.scheduled(
                gha.GitBranchStateStore(bare_c, workdir=self.tmp / 'c-run'),
                MORNING,
                schedule_expr='0 0 * * *',
            )
        self.assertEqual(code_c, 1)
        self.assertEqual(len(err_sends), 2)
        self.assertIn('GitHub Actions 运行日志', err_sends[0][1])
        self.assertNotIn('Google Cloud Run', err_sends[0][1])
        self.assertEqual(json.loads(read_remote_file(bare_c, 'state', 'results/2026-12-23/08.json'))['code'], 1)

        # 8d: Lock push failure aborts BEFORE any AI call or Bark push
        bare_d = init_bare_remote(self.tmp / 'fail-d.git')
        gha.set_active(gha.GitBranchStateStore(bare_d, workdir=self.tmp / 'd-arm'), True)
        ai_before = self.ai_calls
        sends_before = sum(len(v) for v in self.sends.values())
        with patch.object(gha.GitBranchStateStore, '_commit_and_push', return_value=False), \
             patch.object(m, 'collect', side_effect=lambda: make_audit(items)), \
             patch.object(m, 'stamp', return_value=MORNING):
            with self.assertRaisesRegex(RuntimeError, 'lock push failed'):
                gha.scheduled(
                    gha.GitBranchStateStore(bare_d, workdir=self.tmp / 'd-run'),
                    MORNING,
                    schedule_expr='0 0 * * *',
                )
        self.assertEqual(self.ai_calls, ai_before)
        self.assertEqual(sum(len(v) for v in self.sends.values()), sends_before)

        # 8e: Disarmed schedule skips cleanly
        bare_e = init_bare_remote(self.tmp / 'fail-e.git')
        gha.set_active(gha.GitBranchStateStore(bare_e, workdir=self.tmp / 'e-arm'), False)
        with patch.object(m, 'stamp', return_value=MORNING):
            self.assertEqual(
                gha.scheduled(
                    gha.GitBranchStateStore(bare_e, workdir=self.tmp / 'e-run'),
                    MORNING,
                    schedule_expr='0 0 * * *',
                ),
                0,
            )
        self.assertIsNone(read_remote_file(bare_e, 'state', 'slots/2026-12-23/08.json'))

        # 8f: Duplicate Bark destinations rejected
        with patch.dict(m._credentials, {m.second_keyfile: DUMMY[m.keyfile]}), contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(RuntimeError):
                m.bark_targets()

    def test_09_verify_and_archive_retention(self):
        # Verify passes with 2/2 Bark receipts and does not arm state
        with patch.object(m, '_tr_fred_api_fetch', return_value=([make_item(0, 'FRED测试')], 'ok')), \
             patch.object(m, 'collect', side_effect=lambda: make_audit([make_item(1)])), \
             patch.object(m, 'stamp', return_value=MORNING):
            self.assertEqual(gha.verify(self._new_git_store('verify-ok')), 0)
        self.assertEqual([len(v) for v in self.sends.values()], [1, 1])
        receipt = json.loads(read_remote_file(self.bare, 'state', 'checks/latest.json'))
        self.assertEqual(receipt['bark'], {'primary': True, 'secondary': True})
        self.assertIsNone(read_remote_file(self.bare, 'state', gha.STATE))

        # Verify fails cleanly if secondary Bark fails, still persisting diagnostic receipt
        with patch.object(m, '_send_bark', side_effect=lambda u, b, t: {'success': u.endswith('One')}), \
             patch.object(m, '_tr_fred_api_fetch', return_value=([make_item(0, 'FRED测试')], 'ok')), \
             patch.object(m, 'collect', side_effect=lambda: make_audit([make_item(1)])), \
             patch.object(m, 'stamp', return_value=MORNING):
            with self.assertRaisesRegex(RuntimeError, 'Bark'):
                gha.verify(self._new_git_store('verify-bad'))
        bad_receipt = json.loads(read_remote_file(self.bare, 'state', 'checks/latest.json'))
        self.assertEqual(bad_receipt['bark'], {'primary': True, 'secondary': False})

        # Archive retention pruning removes old files (>30d) while keeping recent + state + checks
        store = gha.LocalStateStore(self.tmp / 'prune-store')
        store.put(gha.STATE, gha.encode({'schema': 1, 'active': True, gha.CACHE[0]: {}, gha.CACHE[1]: {}}))
        store.put('checks/latest.json', b'{}')
        store.put('archive/news/2026-11-01.db', b'old')
        store.put('archive/ai-bark/2026-11-01_08-00-00.json', b'old')
        store.put('results/2026-11-01/08.json', b'old')
        store.put('slots/2026-11-01/08.json', b'old')
        store.put('archive/news/2026-12-20.db', b'recent')
        store.put('slots/2026-12-23/08.json', b'recent')

        removed = store.prune_archive(dt.date(2026, 12, 23), keep_days=30)
        self.assertEqual(removed, 4)
        self.assertIsNone(store.get('archive/news/2026-11-01.db', optional=True))
        self.assertIsNone(store.get('slots/2026-11-01/08.json', optional=True))
        self.assertIsNotNone(store.get('archive/news/2026-12-20.db', optional=True))
        self.assertIsNotNone(store.get('slots/2026-12-23/08.json', optional=True))
        self.assertIsNotNone(store.get(gha.STATE, optional=True))
        self.assertIsNotNone(store.get('checks/latest.json', optional=True))

    def test_10_checkout_auth_header_and_secret_scrubbing(self):
        fake_repo = self.tmp / 'checkout-repo'
        fake_repo.mkdir()
        subprocess.run(['git', 'init', str(fake_repo)], check=True, capture_output=True)
        subprocess.run(
            ['git', 'config', '--local', 'http.https://github.com/.extraheader', 'AUTHORIZATION: basic ZHVtbXk='],
            cwd=str(fake_repo),
            check=True,
            capture_output=True,
        )
        headers = gha._read_checkout_git_headers(fake_repo)
        self.assertEqual(headers, [('http.https://github.com/.extraheader', 'AUTHORIZATION: basic ZHVtbXk=')])

        store = gha.GitBranchStateStore(self.bare, workdir=self.tmp / 'auth-test', auth_source_repo=fake_repo)
        self.addCleanup(store.close)
        captured_env = {}

        def fake_run(cmd, **kw):
            captured_env.update(kw['env'])
            return subprocess.CompletedProcess(cmd, 0, '', '')

        with patch.dict(os.environ, {'TR_BARK1': 'leaked', 'TR_DEEPSEEK': 'leaked'}), \
             patch.object(gha.subprocess, 'run', side_effect=fake_run):
            store._git('status')

        self.assertNotIn('TR_BARK1', captured_env)
        self.assertNotIn('TR_DEEPSEEK', captured_env)
        self.assertEqual(captured_env.get('GIT_TERMINAL_PROMPT'), '0')
        self.assertEqual(captured_env.get('GIT_CONFIG_KEY_0'), 'http.https://github.com/.extraheader')
        self.assertEqual(captured_env.get('GIT_CONFIG_VALUE_0'), 'AUTHORIZATION: basic ZHVtbXk=')

    def test_11_upload_files_sensitive_content_audit(self):
        manifest_files = [ROOT / 'app' / rel for rel in json.loads((ROOT / 'app-sha256.json').read_text())]
        extra_files = [
            ROOT / 'app-sha256.json',
            ROOT / '.gitignore',
            ROOT / '.github' / 'workflows' / 'trendradar.yml',
            ROOT / '.github' / 'workflows' / 'keepalive.yml',
            ROOT / 'gha_runner.py',
            ROOT / 'test_gha_runner.py',
            ROOT / 'README.md',
            ROOT / 'README_GHA.md',
            ROOT / 'AGENTS.md',
        ]
        upload_files = manifest_files + extra_files
        self.assertEqual(len(upload_files), 100)

        forbidden_names = {'.env', 'state.json', 'finance-sent.cache', 'fred-sent.cache'}
        secret_patterns = [
            ('deepseek_or_openai_key', re.compile(r'\bsk-[A-Za-z0-9]{16,}\b')),
            ('github_pat', re.compile(r'\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}\b')),
            ('google_api_key', re.compile(r'\bAIza[0-9A-Za-z_-]{35}\b')),
            ('private_key_block', re.compile(r'-----BEGIN [A-Z ]*PRIVATE KEY-----')),
            ('bark_device_url', re.compile(r'https://(?:api|bark)\.day\.app/(?!device_key\b|your_device_key\b|yourkey\b|example\b)[A-Za-z0-9_-]{6,}')),
            ('personal_gmail', re.compile(r'[A-Za-z0-9._%+-]+@gmail\.com')),
            ('local_home_path', re.compile(r'/(?:home|Users)/[A-Za-z0-9._-]+/')),
        ]
        findings = []
        for path in upload_files:
            self.assertTrue(path.is_file(), f'Missing upload file: {path}')
            self.assertNotIn(path.name, forbidden_names)
            self.assertNotIn(path.suffix, {'.cache', '.db', '.zip', '.pem', '.key'})
            text = path.read_text(encoding='utf-8', errors='replace')
            for label, pat in secret_patterns:
                if pat.search(text):
                    if path.resolve() == Path(__file__).resolve() and label in ('bark_device_url', 'local_home_path', 'personal_gmail'):
                        continue
                    findings.append((path.relative_to(ROOT).as_posix(), label))
        self.assertEqual(findings, [], f'Sensitive content detected: {findings}')

    def test_12_run_now_manual_slot_and_0800_delta(self):
        gha.set_active(self._new_git_store('arm'), True)
        early_now = dt.datetime(2026, 12, 23, 3, 55, 0, tzinfo=m.zone)
        initial_items = [make_item(i, '凌晨实测第') for i in range(10)]
        delta_items = initial_items + [make_item(i, '早八新增第') for i in range(10, 13)]

        # Manual run-now at 03:55 CST executes full brief in isolated manual slot
        with patch.object(m, 'collect', side_effect=lambda: make_audit(initial_items)), \
             patch.object(m, 'stamp', return_value=early_now):
            code_now = gha.run_now(self._new_git_store('manual-now'), early_now)
        self.assertEqual(code_now, 0)
        self.assertIsNotNone(read_remote_file(self.bare, 'state', 'slots/2026-12-23/manual-035500.json'))
        self.assertIsNotNone(read_remote_file(self.bare, 'state', 'results/2026-12-23/manual-035500.json'))
        # Official 08:00 slot lock and last_slot remain untouched!
        self.assertIsNone(read_remote_file(self.bare, 'state', 'slots/2026-12-23/08.json'))
        st_after_manual = gha.validate_state(json.loads(read_remote_file(self.bare, 'state', gha.STATE)))
        self.assertTrue(st_after_manual['active'])
        self.assertIsNone(st_after_manual.get('last_slot'))
        self.assertEqual(len(st_after_manual[gha.CACHE[0]]), 10)
        sent_after_manual = len(self.sends[DUMMY[m.keyfile]])
        self.assertGreater(sent_after_manual, 0)

        # Official 08:00 scheduled run still fires cleanly and sends only the 3 delta items
        with patch.object(m, 'collect', side_effect=lambda: make_audit(delta_items)), \
             patch.object(m, 'stamp', return_value=MORNING):
            code_08 = gha.scheduled(self._new_git_store('run-08'), MORNING, schedule_expr='0 0 * * *')
        self.assertEqual(code_08, 0)
        self.assertIsNotNone(read_remote_file(self.bare, 'state', 'slots/2026-12-23/08.json'))
        st_after_08 = gha.validate_state(json.loads(read_remote_file(self.bare, 'state', gha.STATE)))
        self.assertEqual(st_after_08['last_slot'], '2026-12-23/08')
        self.assertEqual(len(st_after_08[gha.CACHE[0]]), 13)
        self.assertGreater(len(self.sends[DUMMY[m.keyfile]]), sent_after_manual)

    def test_13_keepalive_workflow_contract(self):
        ka_path = ROOT / '.github' / 'workflows' / 'keepalive.yml'
        text = ka_path.read_text(encoding='utf-8')
        wf = yaml.safe_load(text)
        triggers = wf.get('on') or wf.get(True)
        self.assertEqual([item['cron'] for item in triggers['schedule']], ['0 2 1,15 * *'])
        self.assertIn('workflow_dispatch', triggers)
        self.assertEqual(wf['permissions'], {'contents': 'write', 'actions': 'write'})
        self.assertEqual(wf['concurrency'], {'group': 'trendradar-keepalive', 'cancel-in-progress': False})
        # Never references any repository secrets
        self.assertNotIn('secrets.', text)
        # Only re-enables inactivity disablement, never overrides manual disablement
        self.assertIn('disabled_inactivity', text)
        self.assertIn('.github/keepalive.txt', text)
        self.assertIn('github-actions[bot]', text)

    def test_14_readme_mermaid_and_agents_rule(self):
        readme = (ROOT / 'README.md').read_text(encoding='utf-8')
        match = re.search(r'```mermaid\n(.*?)\n```', readme, re.S)
        self.assertIsNotNone(match, 'README.md must contain a static Mermaid flowchart block')
        diagram = match.group(1)
        self.assertTrue(diagram.startswith('flowchart TD'))
        for token in ('Cloudflare Workers Cron', 'resolve_slot', 'DeepSeek', 'deliver_bark', 'store.flush'):
            self.assertIn(token, diagram)
        # Ensure balanced subgraph/end blocks and no HTML tags inside Mermaid labels
        self.assertEqual(len(re.findall(r'^\s*subgraph\b', diagram, re.M)), len(re.findall(r'^\s*end\s*$', diagram, re.M)))
        self.assertNotIn('<br', diagram.lower())

        agents = (ROOT / 'AGENTS.md').read_text(encoding='utf-8')
        self.assertIn('README.md', agents)
        self.assertIn('Mermaid', agents)

    def test_15_fedh15_holiday_footnote_and_error_detail(self):
        sample_h15 = (
            '<table id="h15table"><thead><tr>'
            '<th class="colhead" id="instruments">Instruments</th>'
            '<th id="col1" class="colhead">2026<br>Dec<br>22</th>'
            '<th id="col2" class="colhead">2026<br>Dec<br>23</th>'
            '<th id="col3" class="colhead">2026<br>Dec<br>24</th>'
            '<th id="col4" class="colhead">2026<br>Dec<br>25*</th>'
            '<th id="col5" class="colhead">2026<br>Dec<br>28</th>'
            '</tr></thead><tbody><tr><th>Nominal </th></tr>'
            '<tr><th>2-year</th><td>4.85</td><td>4.86</td><td>4.85</td><td>&nbsp;&nbsp;</td><td>4.85</td></tr>'
            '<tr><th>10-year</th><td>5.02</td><td>5.03</td><td>5.04</td><td>&nbsp;&nbsp;</td><td>5.04</td></tr>'
            '<tr><th>30-year</th><td>5.41</td><td>5.42</td><td>5.43</td><td>&nbsp;&nbsp;</td><td>5.44</td></tr>'
            '</tbody></table>'
        ).encode('utf-8')
        anchor = dt.datetime(2026, 12, 30, 20, 1, 0, tzinfo=m.zone)
        with patch.object(m, 'stamp', return_value=anchor):
            rows = m.fixed('fedH15', sample_h15)
        self.assertEqual(len(rows), 3)
        self.assertTrue(all(r['published_at'] == '2026-12-28' for r in rows))
        self.assertIn('4.85%', rows[0]['title'])
        self.assertIn('5.04%', rows[1]['title'])
        self.assertIn('5.44%', rows[2]['title'])

        # All-blank holiday table raises explicit H15_empty
        blank_h15 = (
            '<table id="h15table"><thead><tr>'
            '<th id="col1">2026<br>Dec<br>25*</th>'
            '</tr></thead><tbody><tr><th>Nominal </th></tr>'
            '<tr><th>2-year</th><td>&nbsp;</td></tr>'
            '</tbody></table>'
        ).encode('utf-8')
        with patch.object(m, 'stamp', return_value=anchor):
            with self.assertRaisesRegex(ValueError, 'H15_empty'):
                m.fixed('fedH15', blank_h15)

        # Error formatter preserves safe diagnostics and strips sensitive/URL details
        self.assertEqual(m._fmt_err(ValueError('H15')), 'ValueError: H15')
        self.assertEqual(m._fmt_err(ValueError('stale')), 'ValueError: stale')
        self.assertEqual(m._fmt_err(RuntimeError('failed https://secret.invalid/token=123')), 'RuntimeError')


if __name__ == '__main__':
    unittest.main(verbosity=2)
