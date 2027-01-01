"""The two-node catalog regression must not accept incomplete S3 responses."""

from hashlib import md5, sha256
from io import BytesIO
import json
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import run_mirror_catalog as catalog


class MirrorCatalogTest(unittest.TestCase):
    def test_failed_ready_still_checks_both_signed_operations(self):
        client = Mock()
        client.list_buckets.return_value = {"Buckets": [{"Name": "bucket"}]}
        client.get_object.return_value = {"Body": BytesIO(b"sentinel")}
        body = b'{"checks":{"metadata":{"ready":false,"reason":"timeout"},"data":{"ready":true}}}'
        failed = HTTPError("http://127.0.0.1", 503, "", {}, BytesIO(body))
        pair = Mock()
        pair.endpoint.return_value = "http://127.0.0.1"
        with patch.object(catalog.HTTP, "open", side_effect=failed):
            result = catalog.probe(pair, "a", client, "bucket", b"sentinel")
        self.assertEqual(result, {"get": True, "list": True,
                                  "ready": {"status": 503, "metadata": False,
                                            "metadata_timeout": True, "data": True}})

    def test_failed_ready_reports_only_known_data_failure_reasons(self):
        pair = Mock()
        pair.endpoint.return_value = "http://127.0.0.1"
        for ready, reason, expected in (
            (False, "timeout", "timeout"),
            (False, "insufficient_healthy_nodes", "insufficient_healthy_nodes"),
            (False, "mirror_not_ready", "mirror_not_ready"),
            (False, "private", None),
            (False, {"detail": "private"}, None),
            (True, "timeout", None),
        ):
            with self.subTest(ready=ready, reason=reason):
                data = {"ready": ready, "reason": reason, "node": "private"}
                checks = {"metadata": {"ready": not ready}, "data": data}
                body = json.dumps({"checks": checks}).encode()
                failed = HTTPError("http://127.0.0.1", 503, "", {}, BytesIO(body))
                with patch.object(catalog.HTTP, "open", side_effect=failed):
                    result = catalog.ready(pair, "a")
                fields = {"status": 503, "metadata": not ready, "metadata_timeout": False,
                          "data": ready}
                if expected:
                    fields["data_reason"] = expected
                self.assertEqual(result, fields)

    def test_public_peer_flags_and_bounded_s3_reasons(self):
        body = (b'{"checks":{"metadata":{"ready":false,"reason":"mirror_not_ready",'
                b'"state":"recovering","armed":false,"peer_armed":true,"node":"private"},'
                b'"data":{"ready":true}}}')
        failed = HTTPError("http://127.0.0.1", 503, "", {}, BytesIO(body))
        pair, client = Mock(), Mock()
        pair.endpoint.return_value = "http://127.0.0.1"

        def rejected(reason):
            return catalog.ClientError({"Error": {"Code": "ServiceUnavailable"}, "ResponseMetadata": {
                "HTTPStatusCode": 503, "HTTPHeaders": {"x-ess-mirror-reason": reason}}}, "ListBuckets")

        client.list_buckets.side_effect = rejected("mirror_unarmed")
        client.get_object.side_effect = rejected("private")
        with patch.object(catalog.HTTP, "open", side_effect=failed):
            result = catalog.probe(pair, "a", client, "bucket", b"sentinel")
        self.assertEqual(result["list_reason"], "mirror_unarmed")
        self.assertNotIn("get_reason", result)
        self.assertNotIn("node", result["ready"])
        self.assertEqual(result["ready"]["state"], "recovering")
        self.assertFalse(result["ready"]["armed"])
        self.assertTrue(result["ready"]["peer_armed"])

    def test_failed_probes_do_not_replace_foreground_error_or_pass_alone(self):
        with patch.object(catalog, "probe", return_value={"ready": 503}):
            with self.assertRaisesRegex(ValueError, "PUT failed"):
                with catalog.observe(Mock(), "bucket", b"body"):
                    raise ValueError("PUT failed")
            with self.assertRaisesRegex(AssertionError, "paired readiness"):
                with catalog.observe(Mock(), "bucket", b"body"):
                    pass

    def test_one_failed_stream_cancels_the_other(self):
        def work(number, stop):
            if number == 1:
                raise ValueError("original error")
            self.assertTrue(stop.wait(1))

        with self.assertRaisesRegex(ValueError, "original error"):
            catalog.parallel((0, 1), work)

    @patch.object(catalog, "PARTS", 2)
    @patch.object(catalog, "PART_SIZE", 16)
    def test_completion_requires_final_document_and_multipart_etag(self):
        clients = [Mock(), Mock()]
        clients[0].create_multipart_upload.return_value = {"UploadId": "id"}
        parts = {}

        def upload(**request):
            data = parts[request["PartNumber"]] = request["Body"]
            return {"ETag": f'"{md5(data).hexdigest()}"'}

        for client in clients:
            client.upload_part.side_effect = upload
        complete = clients[1].complete_multipart_upload
        complete.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
        with self.assertRaisesRegex(AssertionError, "completion"):
            catalog.multipart(Mock(), clients, "bucket")
        etag = md5(md5(parts[1]).digest() + md5(parts[2]).digest()).hexdigest()
        complete.return_value = {"Bucket": "bucket", "Key": catalog.KEY, "ETag": f'"{etag}-2"'}
        self.assertEqual(catalog.multipart(Mock(), clients, "bucket"),
                         (f'"{etag}-2"', sha256(parts[1] + parts[2]).digest()))

    def test_readback_rejects_one_bad_peer_or_pending_upload(self):
        clients = [Mock(), Mock()]
        for client in clients:
            client.head_object.return_value = {"ETag": "e", "ContentLength": 4}
            client.list_multipart_uploads.return_value = {}
        clients[1].list_multipart_uploads.return_value = {"Uploads": [{"Key": catalog.KEY}]}
        with patch.object(catalog, "PARTS", 2), patch.object(catalog, "PART_SIZE", 2):
            with self.assertRaisesRegex(AssertionError, "dangling"):
                catalog.readback(clients, "bucket", "e", sha256(b"okay").digest())
            clients[1].list_multipart_uploads.return_value = {}
            for client, data in zip(clients, (b"okay", b"oops")):
                stream = Mock()
                stream.iter_chunks.return_value = [data]
                client.get_object.return_value = {"Body": stream}
            with self.assertRaisesRegex(AssertionError, "content mismatch"):
                catalog.readback(clients, "bucket", "e", sha256(b"okay").digest())


class CapacityTest(unittest.TestCase):
    def test_dirty_and_inconsistent_counters_do_not_overcredit_cache(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from mirror_capacity import NODE_LIMIT, leaf_sample

        with TemporaryDirectory() as root:
            group = Path(root)
            (group / "memory.current").write_text(str(NODE_LIMIT))
            for inactive, expected in [(80, 50), (102, 0), (10, 0)]:
                (group / "memory.stat").write_text(
                    f"anon 1\nfile 100\ninactive_file {inactive}\nfile_dirty 10\nfile_writeback 20\n")
                self.assertEqual(leaf_sample(group)["leaf_free"], expected)

    def test_no_false_success_on_scrub_failure_or_incomplete_queue(self):
        from mirror_capacity import verify_scrubs
        pair = Mock()
        pair.control.return_value.returncode = 0
        pair.control.return_value.stdout = '{"expected":2,"seen":2,"completed":1,"failed":1}'
        with self.assertRaisesRegex(AssertionError, "scrub job failure"):
            verify_scrubs(pair, ["hash"])
        pair.control.return_value.stdout = '{"expected":2,"seen":1,"completed":1,"failed":0}'
        with patch("mirror_capacity.time.monotonic", side_effect=[0, 3601]):
            with self.assertRaisesRegex(AssertionError, "incomplete"):
                verify_scrubs(pair, ["hash"])

    def test_admission_rejection_is_fatal(self):
        pair = Mock()
        pair.control.return_value.returncode = 0
        pair.control.return_value.stdout = '{"s3":{"rejections":0},"peer":{"rejections":1}}'
        with self.assertRaisesRegex(AssertionError, "peer rejected"):
            catalog.admission(pair)

    @patch("mirror_capacity.observe_late_recovery")
    def test_diagnostic_readback_never_clears_a_missed_deadline(self, observe_late):
        from mirror_capacity import recovery_deadline

        pair = Mock(timeout=90)
        error = AssertionError("original deadline")
        with self.assertRaisesRegex(AssertionError, "original deadline") as raised:
            with recovery_deadline(pair, catalog.ready) as (diagnose, late):
                self.assertFalse(late)
                diagnose(error, 10)
                observe_late.assert_called_once_with(pair, 10, catalog.ready)
                self.assertEqual(late, [error])
        self.assertIs(raised.exception, error)
