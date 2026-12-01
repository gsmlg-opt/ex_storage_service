"""Retain daily interoperability and require full acceptance before publication."""
from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[2]


class DailyWorkflowTest(unittest.TestCase):
    def workflow(self, name):
        return (ROOT / ".github/workflows" / name).read_text()

    def test_latest_image_and_github_release_share_the_workflow_revisions_decision(self):
        finalize = self.workflow("release.yml").split("  finalize:\n", 1)[1]
        self.assertIn("ref: ${{ github.workflow_sha }}", finalize)
        self.assertIn("promote-latest", finalize)
        self.assertIn("if: steps.latest.outputs.promote == 'true'", finalize)
        self.assertIn("make_latest: ${{ steps.latest.outputs.promote }}", finalize)

    def test_cached_jobs_recompile_candidate_identity_before_running_child_mix(self):
        for name, job, consumer in (
                ("ci.yml", "compile", None),
                ("cluster-e2e.yml", "tagged-cluster", "mix test"),
                ("cluster-e2e.yml", "cluster-s3", "Start three-node cluster"),
                ("e2e-test.yml", "e2e", "mix assets.deploy"),
                ("cloud-cache-e2e.yml", "cloud-cache-e2e", "mix assets.deploy")):
            with self.subTest(workflow=name, job=job):
                text = self.workflow(name).split(f"  {job}:\n", 1)[1]
                # Next top-level job is outside this candidate's cache boundary.
                text = re.split(r"\n  [a-z][a-z0-9-]*:\n", text, maxsplit=1)[0]
                compile_at = text.index("mix compile --force --warnings-as-errors")
                if consumer:
                    self.assertLess(compile_at, text.index(consumer))

    def test_required_hosted_namespace_setup_retains_each_lane_diagnostics(self):
        correctness = self.workflow("test.yml")
        self.assertIn("runs-on: ubuntu-26.04", correctness)
        self.assertLess(correctness.index("ci_isolation.py --output"),
                        correctness.index("python3 -m unittest discover"))
        self.assertIn("name: correctness-isolation-prerequisite", correctness)
        extended = self.workflow("s3-hardening.yml").split("  extended-lane:\n", 1)[1]
        self.assertIn("runs-on: ubuntu-26.04", extended)
        self.assertIn("${{ matrix.profile }}-isolation'", extended)
        self.assertLess(extended.index("ci_isolation.py --output"),
                        extended.index("--profile '${{ matrix.profile }}'"))

    def test_extended_lanes_install_ripgrep_before_running_workloads(self):
        extended = self.workflow("s3-hardening.yml").split("  extended-lane:\n", 1)[1]
        extended = extended.split("  full-acceptance:\n", 1)[0]
        installation = extended.index("sudo -n apt-get install --yes ripgrep")
        # Namespace setup already updates the Ubuntu package index.
        self.assertLess(extended.index("ci_isolation.py --output"), installation)
        self.assertLess(installation, extended.index("rg --version"))
        self.assertLess(extended.index("rg --version"), extended.index("mix deps.get"))
        self.assertLess(installation, extended.index("--profile '${{ matrix.profile }}'"))

    def test_release_retains_daily_business_and_independent_artifact_gates(self):
        text = self.workflow("release.yml")
        for command in ("run_daily_unit_tests.sh all", "run_hardening_daily.sh",
                        "--verification-profile daily", "core_package.py consumer",
                        "release.py smoke", "verify_published.py"):
            self.assertIn(command, text)
        self.assertNotIn("          mix test\n", text)
        self.assertIn("verify_hardening.py", text)
        self.assertIn("inputs.acceptance_run_id", text)
        self.assertLess(text.index("release.py prepare"), text.index("verify_hardening.py"))
        self.assertLess(text.index("verify_hardening.py"), text.index("release.py commit"))
        self.assertIn('--prepared "$RUNNER_TEMP/prepared-release.json"', text)

    def test_reusable_publication_checks_fresh_candidates_and_public_consumers(self):
        core = self.workflow("publish-core.yml")
        cli = self.workflow("publish-cli.yml")
        self.assertIn("run_daily_unit_tests.sh core", core)
        self.assertIn("core-public-consumer", core)
        self.assertIn("run_daily_unit_tests.sh cli", cli)
        self.assertEqual(2, cli.count("--verification-profile daily"))
        self.assertIn("--package \"$RUNNER_TEMP/published-cli.tar\"", cli)
        sdk = self.workflow("publish-sdk.yml")
        self.assertIn("run_daily_unit_tests.sh sdk", sdk)
        self.assertIn("sdk-public-consumer", sdk)
        self.assertIn("--package-name ex_storage_service_sdk", sdk)

    def test_cli_publication_waits_for_its_sdk_dependency(self):
        text = self.workflow("release.yml")
        cli_job = text.split("  publish-cli:\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("publish-sdk", cli_job)
        finalize = text.split("  finalize:\n", 1)[1]
        self.assertIn("publish-sdk", finalize.split("runs-on", 1)[0])

    def test_image_publication_waits_for_both_native_smokes_and_the_mixed_pair(self):
        workflow = self.workflow("release.yml")
        native = workflow.split("  validate-image:\n", 1)[1].split("  validate-and-tag:\n", 1)[0]
        publish = workflow.split("  validate-and-tag:\n", 1)[1].split("  publish-core:\n", 1)[0]
        self.assertIn("""image_arches='["amd64","arm64"]'""", workflow)
        self.assertIn("ubuntu-26.04-arm", native)
        self.assertIn("push-by-digest=true", native)
        self.assertNotIn("tags:", native)
        self.assertLess(native.index("release.py smoke"), native.index("release-image-"))
        self.assertIn("needs: [validate-candidate, validate-image]", publish)
        self.assertLess(publish.index("mirror_images.py"), publish.index("release.py commit"))
        self.assertLess(publish.index("image-race-check.json"), publish.index("imagetools create --tag"))
        self.assertIn("application/vnd.oci.image.index.v1+json", publish)
        self.assertIn('sha_tag="sha-${RELEASE_SHA:0:7}"', publish)
        self.assertIn('"$RUNNER_TEMP/image-smoke.json"', publish)

    def test_edge_and_sha_tags_share_a_validated_multi_architecture_index(self):
        build = self.workflow("build.yml")
        publish = build.split("  publish:\n", 1)[1]
        self.assertIn("runner: ubuntu-26.04-arm", build)
        self.assertIn("push-by-digest=true", build)
        self.assertIn("needs: build", publish)
        self.assertIn("type=raw,value=edge", publish)
        self.assertIn("type=sha,prefix=sha-", publish)
        self.assertIn('test -z "$release_ref" || test "$tag" = "$IMAGE_NAME:edge"', publish)
        self.assertLess(publish.index("imagetools create --dry-run"), publish.index("imagetools create \"${arguments[@]}\""))

    def test_cli_publication_compiles_with_the_release_rust_toolchain(self):
        toolchain = re.search(r"uses: dtolnay/rust-toolchain@\S+", self.workflow("release.yml"))
        self.assertIsNotNone(toolchain)
        cli = self.workflow("publish-cli.yml")
        self.assertIn(toolchain[0], cli)
        self.assertLess(cli.index(toolchain[0]), cli.index("mix compile --warnings-as-errors"))

    def test_hosted_ci_runs_no_performance_lanes(self):
        hardening = self.workflow("s3-hardening.yml")
        matrix = hardening.split("profile: [", 1)[1].split("]", 1)[0]
        self.assertNotIn("resources", matrix)
        self.assertNotIn(" index,", " " + matrix + ",")
        self.assertIn("index_cluster", matrix)
        self.assertIn("verify --scope functional", hardening)
        self.assertNotIn("  resources:", self.workflow("cli-compatibility.yml"))
        self.assertFalse((ROOT / ".github/workflows/resource-cadence-diagnostic.yml").exists())

    def test_large_topologies_and_resource_jobs_require_manual_selection(self):
        for name in ("cluster-e2e.yml", "cloud-cache-e2e.yml", "e2e-test.yml"):
            text = self.workflow(name)
            self.assertIn("  workflow_dispatch:", text)
            self.assertNotIn("  push:", text)
            self.assertNotIn("  pull_request:", text)
        cli = self.workflow("cli-compatibility.yml")
        for job in ("unit-wire-executable", "providers"):
            self.assertIn(f"  {job}:\n    if: github.event_name == 'workflow_dispatch' && inputs.extended", cli)
        self.assertIn("default: false", cli)
        self.assertIn("run_correctness_tests.py", self.workflow("test.yml"))
        self.assertIn("if-no-files-found: error", self.workflow("test.yml"))


if __name__ == "__main__":
    unittest.main()
