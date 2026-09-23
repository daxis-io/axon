"""Identity, accounting, and parsing checks for qualification-only sampling."""
import unittest
from unittest.mock import Mock, patch
from process_memory_sampler import linux_stat, mac_ps, owned_processes, totals, retained_intervals, estimates, memory, validate_timing, MacBsdInfo, mac_start_identity, mac_process_info


class SamplerChecks(unittest.TestCase):
    def test_mac_process_info_rejects_short_reads_and_access_failures(self):
        for count in (0, 1, 135):
            lib = Mock()
            lib.proc_pidinfo.return_value = count
            with patch('process_memory_sampler.mac_libproc', return_value=lib):
                with self.assertRaisesRegex(OSError, 'incomplete macOS process info'):
                    mac_process_info(34)
            lib.proc_pidpath.assert_not_called()
        lib = Mock()
        lib.proc_pidinfo.return_value = 136
        lib.proc_pidpath.return_value = 0
        with patch('process_memory_sampler.mac_libproc', return_value=lib):
            with self.assertRaisesRegex(OSError, 'executable identity unavailable'):
                mac_process_info(34)

    def test_mac_precise_identity_and_reuse_during_memory_read(self):
        info = MacBsdInfo();info.pbi_pid=34;info.pbi_start_tvsec=100;info.pbi_start_tvusec=10
        old = mac_start_identity(34, info)
        info.pbi_start_tvusec=11
        current = mac_start_identity(34, info)
        self.assertNotEqual(old, current)
        record = dict(pid=34, ppid=1, identity=old, executable='/owned/UI', rss_bytes=999)
        with patch('process_memory_sampler.sys.platform', 'darwin'), patch('process_memory_sampler.mac_process_info', return_value=dict(identity=current, rss_bytes=200, executable='/owned/UI')):
            result = memory(record, {'UI'})
        self.assertIsNone(result['rss_bytes'])
        self.assertIn('PID identity changed', result['memory_error'])
        info.pbi_start_tvusec=1_000_000
        with self.assertRaises(ValueError):mac_start_identity(34, info)
    def test_linux_stat_names_and_start_identity(self):
        tail = ["S", "12"] + ["0"] * 17 + ["9876", "0", "0"]
        p = linux_stat("34 (name with ) and spaces) " + " ".join(tail), "boot")
        self.assertEqual((p["pid"], p["ppid"], p["comm"], p["identity"]),
                         (34, 12, "name with ) and spaces", "boot:34:9876"))

    def test_mac_spaces_and_kib(self):
        p = mac_ps(" 34 12 123 Tue Sep 15 09:12:00 2026 /Applications/Browser App/Browser Process")
        self.assertEqual(p["rss_bytes"], 123 * 1024)
        self.assertEqual(p["executable"], "/Applications/Browser App/Browser Process")
        self.assertIn("Tue Sep 15 09:12:00 2026", p["identity"])

    def test_transitive_orphan_and_pid_reuse(self):
        root = dict(pid=1, ppid=0, identity="root")
        child = dict(pid=2, ppid=1, identity="child")
        grandchild = dict(pid=3, ppid=2, identity="grandchild")
        known = {"root"}
        self.assertEqual({p["identity"] for p in owned_processes([grandchild, child, root], known)},
                         {"root", "child", "grandchild"})
        self.assertEqual(known, {"root", "child", "grandchild"})
        orphan = dict(grandchild, ppid=0)
        reused = dict(child, identity="other", ppid=0)
        self.assertEqual(owned_processes([orphan, reused], known), [orphan])

    def test_exclusive_runtime_includes_launchd_helpers_without_prefix_collisions(self):
        root = '/private/owned-webkit'
        helper = dict(pid=7, ppid=1, identity='helper', executable=root+'/Renderer')
        other = dict(pid=8, ppid=1, identity='other', executable=root+'-unrelated/Renderer')
        system = dict(pid=9, ppid=1, identity='system', executable='/System/Renderer')
        known = set()
        self.assertEqual(owned_processes([helper, other, system], known, root), [helper])
        self.assertEqual(known, {'helper'})
        reused = dict(other, pid=7, identity='reused')
        self.assertEqual(owned_processes([reused, system], known, root), [])

    def test_retained_memory_requires_declared_browser_roles(self):
        records = [dict(rss_bytes=20, pss_bytes=10, role='browser', executable='/owned/UI')]
        cycles = [dict(start_ns=i*250_000_000, end_ns=i*250_000_000+10_000_000,
                       duration_ns=10_000_000, missed_deadline=False,
                       aggregates=totals(records, True), processes=records) for i in range(22)]
        intervals = [dict(execution_id='q', start_ns=5_000_000, end_ns=5_260_000_000)]
        result = estimates(cycles, intervals, 250_000_000, 0, {'UI', 'Renderer'})[0]['metrics']
        self.assertIsNone(result['tree_rss_bytes']['sampled_peak'])
        records.append(dict(rss_bytes=30, pss_bytes=15, role='browser', executable='/owned/Renderer'))
        for cycle in cycles:cycle['aggregates'] = totals(records, True)
        self.assertEqual(estimates(cycles, intervals, 250_000_000, 0, {'UI', 'Renderer'})[0]['metrics']['tree_rss_bytes']['sampled_peak'], 50)

    def test_missing_metrics_do_not_become_zero(self):
        records = [dict(rss_bytes=10, pss_bytes=8, role="browser"),
                   dict(rss_bytes=None, pss_bytes=None, role="unknown")]
        result = totals(records, snapshot_complete=True)
        self.assertIsNone(result["tree_rss_bytes"])
        self.assertEqual(result["partial_tree_rss_bytes"], 10)
        self.assertEqual(result["known_browser_rss_bytes"], 10)
        self.assertEqual(result["unknown_role_count"], 1)
        self.assertIsNone(totals(records[:1], snapshot_complete=False)["tree_rss_bytes"])

    def test_retention_markers_require_order_and_duration(self):
        markers = [dict(event="terminal_cleanup_complete", execution_id="q", writer_id="writer", emitted_ns=10, received_ns=10),
                   dict(event="retained_interval_complete", holds_context_until_ack=True, execution_id="q", writer_id="writer", emitted_ns=5_000_000_010, received_ns=5_000_000_010)]
        self.assertEqual(retained_intervals(markers), [{"execution_id": "q", "start_ns": 10, "end_ns": 5_000_000_010}])
        for bad in [list(reversed(markers)), [markers[0], dict(markers[1], emitted_ns=11)], markers[:1]]:
            with self.assertRaises(ValueError):
                retained_intervals(bad)

    def test_marker_delay_cannot_invent_retention(self):
        with self.assertRaises(ValueError):
            retained_intervals([dict(event="terminal_cleanup_complete", execution_id="q", writer_id="w", emitted_ns=1, received_ns=1),
                                dict(event="retained_interval_complete", holds_context_until_ack=True, execution_id="q", writer_id="w", emitted_ns=2, received_ns=9_000_000_001)])

    def test_cycle_boundaries_and_missing_roles(self):
        totals_none = totals([dict(rss_bytes=20, pss_bytes=10, role="unknown")], True)
        self.assertIsNone(totals_none["known_browser_rss_bytes"])
        aggregates = dict(tree_rss_bytes=20, tree_pss_bytes=10, known_browser_rss_bytes=None, known_browser_pss_bytes=None)
        cycles = [dict(start_ns=i*250_000_000,end_ns=i*250_000_000+10_000_000,
                       duration_ns=10_000_000, missed_deadline=False, aggregates=aggregates) for i in range(22)]
        intervals = [dict(execution_id="q", start_ns=5_000_000,end_ns=5_260_000_000)]
        result = estimates(cycles,intervals,250_000_000,0)[0]["metrics"]
        self.assertEqual(result["tree_rss_bytes"]["retained_sample_count"],21)
        self.assertEqual(result["tree_rss_bytes"]["sampled_peak"],20)
        self.assertIsNone(result["known_browser_rss_bytes"]["sampled_peak"])
        cycles[5]["missed_deadline"] = True
        self.assertIsNone(estimates(cycles,intervals,250_000_000,0)[0]["metrics"]["tree_rss_bytes"]["sampled_peak"])

    def test_multiple_intervals_and_overlap_rejection(self):
        def marker(event, execution, now):
            return dict(event=event, execution_id=execution, writer_id="writer", emitted_ns=now,
                        received_ns=now, holds_context_until_ack=True)
        first = [marker("terminal_cleanup_complete", "a", 1), marker("retained_interval_complete", "a", 6_000_000_001)]
        second = [marker("terminal_cleanup_complete", "b", 7_000_000_001), marker("retained_interval_complete", "b", 13_000_000_001)]
        self.assertEqual(len(retained_intervals(first+second)),2)
        with self.assertRaises(ValueError):
            retained_intervals([first[0], second[0], first[1], second[1]])

    def test_pid_reuse_during_smaps_read_is_unavailable(self):
        tail = ["S", "1"] + ["0"]*17 + ["200", "0", "0"]
        row = dict(pid=2, ppid=1, identity="boot:2:100", comm="child")
        with patch("process_memory_sampler.sys.platform", "linux"), patch("process_memory_sampler.os.readlink", return_value="/bin/child"), patch("process_memory_sampler.Path.read_text", side_effect=["2 (child) " + " ".join(tail[:19]+["100"]+tail[20:]), "Rss: 20 kB\nPss: 10 kB\n", "2 (child) " + " ".join(tail)]):
            result = memory(row, set())
        self.assertIsNone(result["rss_bytes"])
        self.assertIn("PID identity changed", result["memory_error"])

    def test_bad_marker_types_fail_with_value_error(self):
        for execution in ([], {}, None, 1, ""):
            with self.assertRaises(ValueError):
                retained_intervals([dict(event="terminal_cleanup_complete", execution_id=execution,
                                         writer_id="writer", emitted_ns=1, received_ns=1)])

    def test_retained_boundary_gap_and_browser_startup(self):
        def aggregate(browser):
            return dict(tree_rss_bytes=20,tree_pss_bytes=10,known_browser_rss_bytes=browser,known_browser_pss_bytes=browser)
        cycles = [dict(start_ns=i*250_000_000,end_ns=i*250_000_000+10_000_000,
                       duration_ns=10_000_000,missed_deadline=False,aggregates=aggregate(None if i<2 else 10)) for i in range(24)]
        interval = dict(execution_id="q",start_ns=510_000_000,end_ns=5_760_000_000)
        metrics = estimates(cycles,[interval],250_000_000,0)[0]["metrics"]
        self.assertEqual(metrics["known_browser_rss_bytes"]["sampled_peak"],10)
        delayed = dict(interval,end_ns=9_000_000_000)
        self.assertIsNone(estimates(cycles,[delayed],250_000_000,0)[0]["metrics"]["tree_rss_bytes"]["sampled_peak"])

    def test_nonfinite_or_unrepresentable_timing_is_rejected(self):
        for value in (float("nan"), float("inf"), float("-inf")):
            for args in [(value,15,5),(250,value,5),(250,15,value)]:
                with self.assertRaises(ValueError):
                    validate_timing(*args)
        for args in [(0,15,5),(250,0,5),(250,15,-1),(1e308,15,5),(5e-324,15,5),(5e-7,15,5)]:
            with self.assertRaises(ValueError):
                validate_timing(*args)
        validate_timing(250,15,0)


if __name__ == "__main__":
    unittest.main()
