"""Focused shared-account gate and inventory tests for the hosted trial runner."""

import ast
import importlib.util
import sys
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location("combined_rehearsal", Path(__file__).with_name("combined-rehearsal.py"))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
spec = importlib.util.spec_from_file_location("container_trial_planner", Path(__file__).with_name("container-trial-planner.py"))
planner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(planner)


class PlannerTests(unittest.TestCase):
    def test_reads_destination_from_a_product_class_method(self):
        class Registry:
            async def copy(self, account):
                destination = f"registry.example.test/{account}/repository:release"
                return destination

        value = planner.assignment_from(Registry.copy, "destination")
        self.assertEqual(planner.render(value, account="test"), "registry.example.test/test/repository:release")


class InventoryTests(unittest.TestCase):
    def setUp(self):
        self.trial = runner.HostedContainers.__new__(runner.HostedContainers)
        self.trial.account = "fixture"
        self.plan = {"scripts": ["trial-worker"], "application": "trial-app", "registry_repository": "trial-app"}
        self.baseline = {
            "scripts": {"trial-worker-2": "etag"},
            "namespaces": {
                "ns1": ("trial-worker-2", "trial-worker", "Launcher"),
            },
            "applications": {"app1": "trial-app-2"},
            "registry": {"trial-app-2": frozenset({"release"})},
        }
        self.trial.provider_snapshot = Mock(return_value=self.baseline)
        self.trial.worker_receipts = Mock(return_value=[])

    def test_foreign_near_misses_are_allowed(self):
        self.assertEqual(self.trial.opening_inventory(self.plan), self.baseline)

    def test_unattributed_foreign_namespace_is_supported_by_rc03(self):
        self.baseline["namespaces"]["detached"] = (None, "other", "Launcher")
        self.assertEqual(self.trial.opening_inventory(self.plan), self.baseline)

    def test_snapshot_accepts_captured_provider_shapes(self):
        namespace_rows = [
            {"id": f"ns-{index}", "class": "Launcher", "name": "foreign", "script": "foreign-worker"}
            for index in range(23)
        ]
        applications = [{"id": f"app-{index}", "name": f"foreign-app-{index}"} for index in range(5)]
        registry = [{"name": "foreign-image", "tags": ["release"]}]
        envelopes = [
            {"success": True, "result": [{"id": "foreign-worker"}]},
            {"success": True, "result": namespace_rows[:20],
             "result_info": {"page": 1, "per_page": 20, "count": 20, "total_count": 23}},
            {"success": True, "result": namespace_rows[20:],
             "result_info": {"page": 2, "per_page": 20, "count": 3, "total_count": 23}},
            {"success": True, "result": applications},
        ]
        self.trial.provider_origin = "https://provider.example.test"
        self.trial.cfg = {"managementToken": "fixture"}
        self.trial.image_probe = Mock(return_value=registry)
        with patch.object(runner, "request_json", side_effect=[(200, body) for body in envelopes]) as http:
            snapshot = runner.HostedContainers.provider_snapshot(self.trial)
        self.assertEqual(list(snapshot["namespaces"]), [row["id"] for row in namespace_rows])
        self.assertEqual(snapshot["applications"], {row["id"]: row["name"] for row in applications})
        self.assertEqual(snapshot["registry"], {"foreign-image": frozenset({"release"})})
        self.assertTrue(http.call_args_list[2].args[0].endswith("/namespaces?page=2&per_page=100"))
        self.assertTrue(http.call_args_list[3].args[0].endswith("/containers/applications"))

    def test_unbounded_applications_read_accepts_raw_array(self):
        self.trial.provider_origin = "https://provider.example.test"
        self.trial.cfg = {"managementToken": "fixture"}
        apps = [{"id": "application", "name": "foreign-app"}]
        with patch.object(runner, "request_json", return_value=(200, apps)):
            self.assertEqual(self.trial.inventory(self.trial.account_root + "/containers/applications", cursor=True), apps)

    def test_exact_identity_collisions_are_refused(self):
        for kind, key, value in (
            ("scripts", "trial-worker", "etag"),
            ("namespaces", "ns3", ("trial-worker", None, "Launcher")),
            ("applications", "app2", "trial-app"),
            ("registry", "trial-app", frozenset({"release"})),
        ):
            with self.subTest(kind=kind):
                self.baseline[kind][key] = value
                with self.assertRaisesRegex(RuntimeError, f"^Trial ownership collision: {kind}$"):
                    self.trial.opening_inventory(self.plan)
                del self.baseline[kind][key]

    def test_inventories_continue_until_the_terminal_page(self):
        cases = (
            (True, {"next_page_token": "opaque", "page_token": ""}, {"page_token": "opaque"}, "page_token", "opaque"),
            (False, {"page": 1, "total_pages": 2, "total_count": 2, "per_page": 1},
             {"page": 2, "total_pages": 2}, "page", 2),
        )
        for cursor, first, second, param, value in cases:
            with self.subTest(cursor=cursor):
                rows = [{"id": "1"}, {"id": "2"}]
                self.trial.inventory_page = Mock(side_effect=[(rows[:1], first), (rows[1:], second)])
                self.assertEqual(self.trial.inventory("/inventory", cursor=cursor), rows)
                self.assertEqual(self.trial.inventory_page.call_args.args[1][param], value)

    def test_repeated_id_is_an_incomplete_inventory(self):
        row = {"id": "duplicate"}
        self.trial.inventory_page = Mock(side_effect=[([row], {"next_page_token": "opaque"}), ([row], {})])
        with self.assertRaisesRegex(AssertionError, "repeated an ID"):
            self.trial.inventory("/inventory", cursor=True)

    def test_incomplete_metadata_is_rejected(self):
        row = [{"id": "1"}]
        cases = (
            (True, {"per_page": 1}, "no continuation"),
            (True, {"count": 0}, "count mismatch"),
            (True, {"total_count": 0}, "total_count mismatch"),
            (True, {"total_count": 2}, "ended before total_count"),
            (True, {"page_token": "unexpected"}, "cursor echo mismatch"),
            (False, None, "Missing paginated inventory metadata"),
            (False, {"page": 1, "total_pages": "1"}, "Invalid inventory total_pages"),
            (False, {"page": 2, "total_pages": 2}, "page number mismatch"),
            (False, {"page": 1, "total_pages": 1, "next_page_token": "cursor"}, "Mixed inventory"),
            (False, {"page": 1, "total_pages": 2, "total_count": 1, "per_page": 1}, "continuation is inconsistent"),
        )
        for cursor, metadata, message in cases:
            with self.subTest(metadata=metadata):
                self.trial.inventory_page = Mock(return_value=(row, metadata))
                with self.assertRaisesRegex(AssertionError, message):
                    self.trial.inventory("/inventory", cursor=cursor)

    def test_numbered_inventory_cannot_end_before_its_total(self):
        self.trial.inventory_page = Mock(side_effect=[
            ([{"id": "first"}], {"page": 1, "per_page": 1, "count": 1, "total_count": 2}),
            ([], {"page": 2, "per_page": 1, "count": 0, "total_count": 2}),
        ])
        with self.assertRaisesRegex(AssertionError, "continuation is inconsistent"):
            self.trial.inventory("/inventory")

    def test_numbered_inventory_can_finish_using_reported_page_size(self):
        rows = [{"id": str(index)} for index in range(3)]
        self.trial.inventory_page = Mock(side_effect=[
            (rows[:2], {"page": 1, "per_page": 2}),
            (rows[2:], {"page": 2, "per_page": 2}),
        ])
        self.assertEqual(self.trial.inventory("/inventory"), rows)

    def test_numbered_inventory_rejects_changing_total(self):
        self.trial.inventory_page = Mock(side_effect=[
            ([{"id": "1"}], {"page": 1, "per_page": 1, "total_count": 3}),
            ([{"id": "2"}], {"page": 2, "per_page": 1, "total_count": 2}),
        ])
        with self.assertRaisesRegex(AssertionError, "total_count mismatch"):
            self.trial.inventory("/inventory")

    def test_total_pages_without_count_requires_full_nonterminal_page(self):
        self.trial.inventory_page = Mock(return_value=([{"id": "1"}], {"page": 1, "per_page": 2, "total_pages": 2}))
        with self.assertRaisesRegex(AssertionError, "Short nonterminal numbered page"):
            self.trial.inventory("/inventory")
        self.trial.inventory_page.assert_called_once()

    def test_bare_array_is_rejected_outside_unbounded_applications(self):
        self.trial.provider_origin = "https://provider.example.test"
        self.trial.cfg = {"managementToken": "fixture"}
        with patch.object(runner, "request_json", return_value=(200, [{"id": "namespace"}])):
            with self.assertRaisesRegex(AssertionError, "Malformed inventory envelope"):
                self.trial.inventory(self.trial.account_root + "/workers/durable_objects/namespaces")

    def test_durable_object_health_accepts_additional_fields(self):
        for counts in ({"active": 0, "starting": 0, "assigned": 2}, {"active": 0, "starting": 0}):
            self.trial.verify_empty_application({"health": {"instances": counts}})
        for counts in ({"active": 0, "assigned": 0}, {"active": False, "starting": 0}, {"active": 1, "starting": 0}):
            with self.subTest(counts=counts), self.assertRaises(AssertionError):
                self.trial.verify_empty_application({"health": {"instances": counts}})

    def test_exact_inactive_placement_is_terminal(self):
        observed = {"id": "actor", "application_id": "owned", "status": {"state": "inactive"}}
        self.trial.verify_stopped_placement(observed, "actor", "owned")
        with self.assertRaises(AssertionError):
            self.trial.verify_stopped_placement(observed, "other", "owned")
        with self.assertRaises(AssertionError):
            self.trial.verify_stopped_placement({**observed, "status": {"state": "active"}}, "actor", "owned")

    def test_failed_placement_requires_exact_settlement_and_prior_committed_work(self):
        stop = "2026-11-29T04:45:08.279000+00:00"
        observed = {"id": "actor", "application_id": "owned", "image": "pinned",
                    "status": {"state": "failed", "updated_at": stop, "exit_code": 137}}
        proof = {"actor": "actor", "application": "owned", "image": "pinned", "stopped_at": stop,
                 "accepted_at": "2026-11-29T04:45:14+00:00", "settled_state": "failed", "settled_exit": 137,
                 "registry_closed": True, "has_start": True, "fatal": None,
                 "committed_at": "2026-11-29T04:45:03.418000+00:00"}
        self.assertEqual(self.trial.verify_stopped_placement(observed, "actor", "owned", proof),
                         {"provider_state": "failed", "exit_code": 137, "commit_to_stop_seconds": 4.861})
        with self.assertRaisesRegex(AssertionError, "no settlement proof"):
            self.trial.verify_stopped_placement(observed, "actor", "owned")
        startup_failure = {**observed, "status": {**observed["status"], "exit_code": 50}}
        with self.assertRaisesRegex(AssertionError, "startup fatal"):
            self.trial.verify_stopped_placement(startup_failure, "actor", "owned", {**proof, "settled_exit": 50})
        for change in ({"committed_at": None}, {"committed_at": stop},
                       {"committed_at": "2026-11-29T04:45:09+00:00"}, {"fatal": "guest-init"},
                       {"accepted_at": None}, {"registry_closed": False}, {"has_start": False},
                       {"settled_state": "stopped"}, {"settled_exit": 50}, {"stopped_at": None},
                       {"actor": "another"}, {"application": "foreign"}, {"image": "foreign"}):
            with self.subTest(change=change), self.assertRaises(AssertionError):
                self.trial.verify_stopped_placement(observed, "actor", "owned", {**proof, **change})

    def test_successful_stopped_placement_is_terminal(self):
        observed = {"id": "actor", "application_id": "owned", "status": {"state": "stopped"}}
        self.trial.verify_stopped_placement(observed, "actor", "owned")

    def test_unattributed_recorded_namespace_is_a_teardown_leftover(self):
        self.plan["installation"] = "fixture"
        after = deepcopy(self.baseline)
        after["namespaces"]["owned-id"] = (None, None, "Launcher")
        self.trial.provider_snapshot.return_value = after
        self.trial.worker_receipts.return_value = [{"namespaces": {"Launcher": "owned-id"}}]
        self.trial.release_primary = Mock()
        self.trial.install = Mock(return_value=None)
        with patch.object(runner, "evidence") as emit, self.assertRaisesRegex(AssertionError, "still present"):
            self.trial.teardown(self.baseline, self.plan, None, None)
        closing, = [record for stage, record in (call.args for call in emit.call_args_list)
                    if stage == "closing-provider-inventory"]
        self.assertEqual(closing["trial_leftovers"]["namespaces"], ["owned-id"])
        self.assertFalse(closing["foreign_drift"])

    def test_script_list_requires_single_page_completeness(self):
        rows = [{"id": "worker"}]
        self.trial.inventory_page = Mock(return_value=(rows, {}))
        self.assertEqual(self.trial.scripts(), {"worker"})
        self.trial.inventory_page.assert_called_once_with("/client/v4/accounts/fixture/workers/scripts", {})
        self.trial.inventory_page.return_value = rows, {"total_count": 2}
        with self.assertRaisesRegex(AssertionError, "ended before total_count"):
            self.trial.scripts()
        self.trial.inventory_page.return_value = rows, {"next_page_token": "cursor"}
        with self.assertRaisesRegex(AssertionError, "Invalid inventory cursor continuation"):
            self.trial.scripts()

    def test_receipt_verification_checks_the_second_namespace_page(self):
        self.trial.scripts = Mock(return_value=set())
        self.trial.provider = Mock()
        self.trial.inventory_page = Mock(side_effect=[
            ([{"id": "foreign"}], {"page": 1, "total_pages": 2, "per_page": 1}),
            ([{"id": "trial-ns"}], {"page": 2, "total_pages": 2}),
        ])
        with self.assertRaises(AssertionError):
            self.trial.verify_receipts_absent([{"script": "trial-worker", "namespaces": {"class": "trial-ns"}}])
        self.assertEqual(self.trial.inventory_page.call_count, 2)
        self.trial.provider.assert_not_called()

    def test_foreign_drift_is_reported_without_marking_leftovers(self):
        after = deepcopy(self.baseline)
        after["scripts"]["another-foreign-script"] = "etag"
        after["scripts"]["trial-worker-2"] = "updated"
        del after["namespaces"]["ns1"]
        self.trial.provider_snapshot.return_value = after
        with unittest.mock.patch.object(runner, "evidence", wraps=runner.evidence) as emit:
            self.trial.closing_inventory(self.baseline, self.plan)
        stage, receipt = emit.call_args.args
        self.assertEqual(stage, "closing-provider-inventory")
        self.assertTrue(receipt["foreign_drift"])
        self.assertFalse(any(receipt["trial_leftovers"].values()))
        self.assertEqual(receipt["changes"]["scripts"]["changed"], [{"id": "trial-worker-2", "matches_plan": False}])
        self.assertEqual(receipt["changes"]["scripts"]["added"], [{"id": "another-foreign-script", "matches_plan": False}])
        self.assertEqual(receipt["changes"]["namespaces"]["removed"], [{"id": "ns1", "matches_plan": False}])

    def test_teardown_failure_still_records_inventory_and_preserves_journey_error(self):
        self.plan["installation"] = "fixture"
        original = ValueError("injected activation failure")
        after = deepcopy(self.baseline)
        after["applications"]["partial-app-id"] = self.plan["application"]
        self.trial.provider_snapshot.side_effect = [self.baseline, after]
        self.trial.enable = Mock(side_effect=original)
        self.trial.release_primary = Mock(side_effect=RuntimeError("injected release failure"))
        self.trial.install = Mock(side_effect=LookupError("injected installation read failure"))
        with unittest.mock.patch.object(runner, "evidence", wraps=runner.evidence) as emit:
            with self.assertRaises(ValueError) as failure:
                self.trial.run(self.plan)
        self.assertIs(failure.exception, original)
        self.assertEqual(self.trial.provider_snapshot.call_count, 2)
        receipts = [call.args for call in emit.call_args_list]
        self.assertIn(("trial-teardown-failed", {"step": "release-primary", "error_type": "RuntimeError"}), receipts)
        closing, = [record for stage, record in receipts if stage == "closing-provider-inventory"]
        self.assertEqual(closing["trial_leftovers"]["applications"], ["partial-app-id"])
        self.assertEqual(closing["changes"]["applications"]["added"], [{"id": "partial-app-id", "matches_plan": True}])
        self.assertFalse(closing["foreign_drift"])

    def test_disconnect_failure_remains_primary_when_snapshot_also_fails(self):
        self.plan["installation"] = "fixture"
        original = RuntimeError("injected disconnect failure")
        self.trial.release_primary = Mock()
        self.trial.install = Mock(return_value={"installation_id": "fixture"})
        self.trial.disconnect = Mock(side_effect=original)
        self.trial.provider_snapshot.side_effect = TimeoutError("injected snapshot failure")
        with unittest.mock.patch.object(runner, "evidence", wraps=runner.evidence) as emit:
            with self.assertRaises(RuntimeError) as failure:
                self.trial.teardown(self.baseline, self.plan, None, None)
        self.assertIs(failure.exception, original)
        self.assertEqual([call.args[1]["step"] for call in emit.call_args_list], ["disconnect", "closing-inventory"])


class HostedRc08EvidenceTests(unittest.TestCase):
    def test_hosted_entrypoint_checks_capability_evidence(self):
        argv = ["runner", "--containers-hosted-shape", "--hosted-containers-config", "config.json"]
        with patch.object(sys, "argv", argv), patch.object(runner, "HostedContainers") as trial:
            runner.main()
        trial.return_value.run.assert_called_once_with(verify_guest_capabilities=True)

    def test_startup_labels_match_product_codes(self):
        path = Path(__file__).resolve().parents[4] / "api/src/worker/remote/guest_init.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        table, = [node for node in tree.body if isinstance(node, ast.AnnAssign)
                  and isinstance(node.target, ast.Name) and node.target.id == "STARTUP_EXIT_CODES"]
        self.assertEqual(runner.PRE_HELLO_EXIT_STEPS, {v: k for k, v in ast.literal_eval(table.value).items()})

    def test_provider_exit_can_identify_pre_hello_failure_without_signed_fatal(self):
        trial = runner.HostedContainers.__new__(runner.HostedContainers)
        observation = dict(state="failed", started_at=None, stopped_at="2026-11-28T21:00:30Z", exit_code=50,
                           get_count=4, first_observed_at="2026-11-28T21:00:00Z",
                           last_observed_at="2026-11-28T21:00:30Z", last_result="present")
        with patch.object(runner, "evidence") as emit:
            trial.record_enable_failure({"result": {"container_qualification": {
                "provider_observation": {**observation, "actor_id": "private"},
            }}})
        self.assertEqual(emit.call_args.args[1]["container_qualification"], {
            "provider_exit_step": "guest-pipes", "provider_observation": observation,
        })


class EnableDeadlineTests(unittest.TestCase):
    def setUp(self):
        self.trial = runner.HostedContainers.__new__(runner.HostedContainers)
        self.trial.deadline = 20 * 60
        self.trial.enable_attempts = []
        self.trial.canaries = Mock()
        self.trial.observe_scheduler = Mock()
        self.now = 0
        clock = patch.multiple(runner.time, monotonic=lambda: self.now, sleep=self.advance)
        clock.start()
        self.addCleanup(clock.stop)

    def advance(self, _seconds):
        self.now += 200

    def test_enable_budget_covers_three_attempts_and_both_retry_delays(self):
        budget = self.trial.enable_result_seconds
        self.assertEqual(budget, 3 * (90 + 180) + 15 + 45 + 30)
        self.assertEqual(self.trial.active_window(budget), 900)
        self.now = 400
        self.assertEqual(self.trial.active_window(budget), 800)

    def test_disconnect_poll_reserves_readback_time(self):
        with patch.object(runner.Rehearsal, "completed") as completed:
            self.trial.completed("job", "disconnected", window=runner.DISCONNECT_RESULT_SECONDS)
        completed.assert_called_once_with("job", "disconnected", window=210)

    def test_enable_polls_past_old_deadline_while_the_job_is_retrying(self):
        result = {"outcome": "enabled"}
        self.trial.send = Mock(side_effect=[
            {"status": "running"},
            {"status": "queued", "error": {"code": "CF_DEPLOYMENT_UNVERIFIED"}},
            {"status": "succeeded", "result": result, "attempt": 2},
        ])
        self.trial.canaries.side_effect = [0, 0, 0, 0, 1, 1, 1]
        self.assertEqual(self.trial.completed("job", "enabled", window=self.trial.enable_result_seconds), result)
        self.assertEqual(self.trial.enable_attempts, [2])
        self.assertEqual(self.trial.send.call_count, 3)
        self.assertEqual(self.trial.observe_scheduler.call_count, 3)

    def test_enable_accepts_a_settled_replacement_within_the_trial_cap(self):
        result = {"outcome": "enabled", "container_qualification_attempts": [
            {"attempt": 1}, {"attempt": 2, "retry_reason": "placement-never-visible"},
        ]}
        self.trial.send = Mock(return_value={"status": "succeeded", "result": result, "attempt": 1})
        self.trial.canaries.side_effect = [2, 2, 2]
        self.assertEqual(self.trial.completed("job", "enabled"), result)
        self.assertEqual(self.trial.enable_attempts, [1])
        self.trial.send.assert_called_once_with("/api/platform-jobs/job", method="GET")

    def test_enable_stops_on_the_first_terminal_failure(self):
        for status in ("requires_action", "failed"):
            with self.subTest(status=status):
                self.trial.send = Mock(side_effect=[
                    {"status": status, "result": {"code": "CF_DEPLOYMENT_UNVERIFIED"}},
                    {},
                    None,
                ])
                with self.assertRaisesRegex(RuntimeError, "Enable did not succeed.*CF_DEPLOYMENT_UNVERIFIED"):
                    self.trial.completed("job", "enabled", window=self.trial.enable_result_seconds)
                self.assertEqual(self.now, 0)
                self.assertEqual(self.trial.send.call_args_list, [
                    unittest.mock.call("/api/platform-jobs/job", method="GET"),
                    unittest.mock.call("/api/capacity/cloudflare", method="GET"),
                    unittest.mock.call("/api/platform-jobs/job/cancel"),
                ])
                self.trial.observe_scheduler.assert_not_called()

    def test_enable_records_early_cleanup_diagnostics_before_cancellation(self):
        qualification = {
            "stage": "guest-init", "fatal_stage": "guest-init", "exception_class": "GuestInitError",
            "reason": "capabilities", "child_returncode": 1,
            "startup_facts": {"child": {"CapInh": "0000000000000020"}},
            "close_code": 1011, "close_category": "internal",
            "provider_terminal_state": "failed", "provider_exit_code": 1,
        }
        self.trial.send = Mock(side_effect=[
            {"status": "queued", "error": {"code": "CF_CONTAINERS_CLEANUP_PENDING"}},
            {"deployment": {"container_qualification": {**qualification, "raw_reason": "private"},
                            "container_qualification_attempts": [{"attempt": 1}]}},
            None,
        ])
        with patch.object(runner, "evidence") as emit:
            with self.assertRaisesRegex(RuntimeError, "CF_CONTAINERS_CLEANUP_PENDING"):
                self.trial.completed("job", "enabled", window=self.trial.enable_result_seconds)
        emit.assert_called_once_with("hosted-shaped-enable-failed", {
            "code": "CF_CONTAINERS_CLEANUP_PENDING", "canary_failure": None,
            "container_qualification_attempts": [{"attempt": 1}],
            "container_qualification": qualification,
        })
        self.trial.send.assert_called_with("/api/platform-jobs/job/cancel")

    def test_enable_stops_if_the_paid_canary_does_not_settle(self):
        self.trial.send = Mock(return_value={"status": "running"})
        self.trial.canaries.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "Container canary did not settle"):
            self.trial.completed("job", "enabled", window=self.trial.enable_result_seconds)
        self.assertEqual(self.now, 200)
        self.trial.send.assert_called_with("/api/platform-jobs/job/cancel")


if __name__ == "__main__":
    unittest.main()
