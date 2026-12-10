# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tier 1 seam and black-box bash smoke tests for scripts/aws_collect.sh."""

import io
import json
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from tests.harness import (
    ALL_DOC_ANCHORS,
    LIMITATION_REGISTRY,
    SCHEMA_PROFILES_BY_HYPERSCALER,
    CmdResult,
    FakeRuntime,
    assert_valid_manifest_v2,
    extract_embedded_python,
    load_embedded_python,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
AWS_SCRIPT = REPO_ROOT / "scripts" / "aws_collect.sh"

# Fixed deterministic clock: 2026-04-15T12:00:00Z -> last complete month is 2026-03
FIXED_NOW_EPOCH = datetime(2026, 4, 15, 12, 0, 0, tzinfo=timezone.utc).timestamp()


class FakeAwsEnvironment:
    """In-memory AWS CLI boundary fake for FakeRuntime.run_cmd.

    Simulates STS, Organizations, Billing Views, Billing Conductor, Data Exports,
    Legacy CUR, S3 (buckets, objects, server-side copy, multipart s3 cp, downloads),
    Savings Plans, EC2/RDS RIs, Invoicing, and Cost Explorer.
    """

    def __init__(
        self,
        *,
        account_id: str = "123456789012",
        arn: str = "arn:aws:sts::123456789012:assumed-role/ico-readonly/session",
        org_response: Optional[Tuple[int, str, str]] = None,
        billing_views: Optional[List[Dict[str, Any]]] = None,
        billing_groups: Optional[List[Dict[str, Any]]] = None,
        cur2_exports: Optional[List[Dict[str, Any]]] = None,
        legacy_curs: Optional[List[Dict[str, Any]]] = None,
        bucket_locations: Optional[Dict[str, Any]] = None,
        bucket_versioning_stdout: Optional[Dict[str, str]] = None,
        bucket_encryption: Optional[Dict[str, Any]] = None,
        bucket_pab: Optional[Dict[str, Any]] = None,
        bucket_policies: Optional[Dict[str, str]] = None,
        s3_objects: Optional[Dict[Tuple[str, str], Dict[str, Any]]] = None,
        inaccessible_buckets: Optional[set] = None,
    ) -> None:
        self.account_id = account_id
        self.arn = arn
        if org_response is None:
            org_payload = json.dumps(
                {"Organization": {"Id": "o-example123", "MasterAccountId": account_id}}
            )
            self.org_response = (0, org_payload, "")
        else:
            self.org_response = org_response

        self.billing_views = (
            billing_views
            if billing_views is not None
            else [
                {
                    "arn": f"arn:aws:billing::{account_id}:billingview/primary",
                    "name": "Primary",
                    "billingViewType": "PRIMARY",
                    "ownerAccountId": account_id,
                }
            ]
        )
        self.billing_groups = billing_groups if billing_groups is not None else []
        self.cur2_exports = cur2_exports if cur2_exports is not None else []
        self.legacy_curs = legacy_curs if legacy_curs is not None else []

        self.bucket_locations: Dict[str, Any] = (
            dict(bucket_locations) if bucket_locations is not None else {"example-dest": None}
        )
        self.bucket_versioning_stdout: Dict[str, str] = (
            dict(bucket_versioning_stdout) if bucket_versioning_stdout is not None else {"example-dest": ""}
        )
        self.bucket_encryption: Dict[str, Any] = (
            dict(bucket_encryption)
            if bucket_encryption is not None
            else {
                "example-dest": {
                    "ServerSideEncryptionConfiguration": {
                        "Rules": [
                            {
                                "ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"},
                                "BucketKeyEnabled": True,
                            }
                        ]
                    }
                }
            }
        )
        self.bucket_pab: Dict[str, Any] = (
            dict(bucket_pab)
            if bucket_pab is not None
            else {
                "example-dest": {
                    "PublicAccessBlockConfiguration": {
                        "BlockPublicAcls": True,
                        "IgnorePublicAcls": True,
                        "BlockPublicPolicy": True,
                        "RestrictPublicBuckets": True,
                    }
                }
            }
        )
        default_tls_policy = json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Sid": "DenyInsecureTransport",
                        "Effect": "Deny",
                        "Principal": "*",
                        "Action": "s3:*",
                        "Resource": [
                            "arn:aws:s3:::example-dest",
                            "arn:aws:s3:::example-dest/*",
                        ],
                        "Condition": {"Bool": {"aws:SecureTransport": "false"}},
                    }
                ],
            }
        )
        self.bucket_policies: Dict[str, str] = (
            dict(bucket_policies) if bucket_policies is not None else {"example-dest": default_tls_policy}
        )
        self.inaccessible_buckets = set(inaccessible_buckets or ())

        # (bucket, key) -> {"body": bytes, "size": int, "etag": str, "sha256": str, "checksum_type": str}
        self.s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = dict(s3_objects or {})
        self.uploaded_objects: Dict[Tuple[str, str], bytes] = {}
        self.copied_objects: List[Dict[str, Any]] = []
        self.savings_plans: List[Dict[str, Any]] = []
        self.ec2_regions: List[str] = ["us-east-1"]
        self.ec2_ris: Dict[str, List[Dict[str, Any]]] = {}
        self.rds_ris: Dict[str, List[Dict[str, Any]]] = {}
        self.invoice_summaries_by_period: Dict[str, List[Dict[str, Any]]] = {}
        self.invoicing_access_denied: bool = False
        self.ce_usage_handler: Any = None
        self.ce_commitments_handler: Any = None

    @staticmethod
    def _parse_aws_cmd(cmd: Tuple[str, ...]) -> Tuple[Optional[str], Optional[str], List[str]]:
        """Extract (--profile, --region, remaining service+op+args) from an aws CLI invocation."""
        assert cmd[0] == "aws", f"Unexpected binary: {cmd[0]!r}"
        profile = None
        region = None
        rest: List[str] = []
        i = 1
        while i < len(cmd):
            tok = cmd[i]
            if tok == "--profile":
                profile = cmd[i + 1]
                i += 2
            elif tok == "--region":
                region = cmd[i + 1]
                i += 2
            elif tok == "--output":
                i += 2
            else:
                rest.append(tok)
                i += 1
        return profile, region, rest

    @staticmethod
    def _flag_val(args: List[str], flag: str) -> Optional[str]:
        if flag in args:
            idx = args.index(flag)
            if idx + 1 < len(args):
                return args[idx + 1]
        return None

    def handle(self, cmd: Tuple[str, ...], **_kwargs: Any) -> CmdResult:
        _profile, region, rest = self._parse_aws_cmd(cmd)
        if len(rest) < 2:
            return CmdResult(1, "", f"Malformed aws command: {cmd!r}")
        service, op = rest[0], rest[1]
        op_args = rest[2:]

        if service == "sts" and op == "get-caller-identity":
            return CmdResult(
                0,
                json.dumps(
                    {
                        "UserId": "AROAEXAMPLE:session",
                        "Account": self.account_id,
                        "Arn": self.arn,
                    }
                ),
                "",
            )

        if service == "iam" and op in ("list-attached-user-policies", "list-attached-role-policies"):
            return CmdResult(0, json.dumps({"AttachedPolicies": [{"PolicyName": "ReadOnlyAccess"}]}), "")

        if service == "organizations" and op == "describe-organization":
            rc, out, err = self.org_response
            return CmdResult(rc, out, err)

        if service == "billing" and op == "list-billing-views":
            return CmdResult(0, json.dumps({"billingViews": self.billing_views}), "")

        if service == "billingconductor" and op == "list-billing-groups":
            return CmdResult(0, json.dumps({"BillingGroups": self.billing_groups}), "")

        if service == "bcm-data-exports":
            if op == "list-exports":
                summaries = [
                    {"ExportArn": e["arn"], "ExportName": e["name"], "ExportStatus": e.get("status", {"StatusCode": "HEALTHY"})}
                    for e in self.cur2_exports
                ]
                return CmdResult(0, json.dumps({"Exports": summaries}), "")
            if op == "get-export":
                arn = self._flag_val(op_args, "--export-arn")
                for e in self.cur2_exports:
                    if e["arn"] == arn:
                        return CmdResult(
                            0,
                            json.dumps(
                                {
                                    "Export": e["export"],
                                    "ExportStatus": e.get("status", {"StatusCode": "HEALTHY"}),
                                }
                            ),
                            "",
                        )
                return CmdResult(1, "", f"ResourceNotFoundException: {arn}")
            if op == "list-executions":
                arn = self._flag_val(op_args, "--export-arn")
                for e in self.cur2_exports:
                    if e["arn"] == arn:
                        return CmdResult(0, json.dumps({"Executions": e.get("executions", [])}), "")
                return CmdResult(0, json.dumps({"Executions": []}), "")

        if service == "cur" and op == "describe-report-definitions":
            return CmdResult(0, json.dumps({"ReportDefinitions": self.legacy_curs}), "")

        if service == "s3api":
            bucket = self._flag_val(op_args, "--bucket") or ""
            if bucket in self.inaccessible_buckets:
                return CmdResult(1, "", f"An error occurred (NoSuchBucket): {bucket}")

            if op == "get-bucket-location":
                if bucket not in self.bucket_locations:
                    return CmdResult(1, "", f"An error occurred (NoSuchBucket): {bucket}")
                return CmdResult(0, json.dumps({"LocationConstraint": self.bucket_locations[bucket]}), "")

            if op == "get-bucket-encryption":
                if bucket in self.bucket_encryption:
                    return CmdResult(0, json.dumps(self.bucket_encryption[bucket]), "")
                return CmdResult(1, "", "ServerSideEncryptionConfigurationNotFoundError")

            if op == "get-public-access-block":
                if bucket in self.bucket_pab:
                    return CmdResult(0, json.dumps(self.bucket_pab[bucket]), "")
                return CmdResult(1, "", "NoSuchPublicAccessBlockConfiguration")

            if op == "get-bucket-policy":
                if bucket in self.bucket_policies:
                    return CmdResult(0, json.dumps({"Policy": self.bucket_policies[bucket]}), "")
                return CmdResult(1, "", "NoSuchBucketPolicy")

            if op == "get-bucket-versioning":
                return CmdResult(0, self.bucket_versioning_stdout.get(bucket, ""), "")

            if op == "put-object":
                key = self._flag_val(op_args, "--key") or ""
                body_path = self._flag_val(op_args, "--body") or ""
                raw = Path(body_path).read_bytes()
                self.uploaded_objects[(bucket, key)] = raw
                self.s3_objects[(bucket, key)] = {
                    "body": raw,
                    "size": len(raw),
                    "etag": "put-etag-1",
                }
                return CmdResult(0, json.dumps({"ETag": '"put-etag-1"'}), "")

            if op == "delete-object":
                key = self._flag_val(op_args, "--key") or ""
                self.s3_objects.pop((bucket, key), None)
                self.uploaded_objects.pop((bucket, key), None)
                return CmdResult(0, "", "")

            if op == "get-object":
                key = self._flag_val(op_args, "--key") or ""
                out_path = op_args[-1]
                obj = self.s3_objects.get((bucket, key))
                if obj is None:
                    return CmdResult(1, "", f"An error occurred (NoSuchKey): {key}")
                Path(out_path).write_bytes(obj.get("body", b""))
                return CmdResult(0, json.dumps({"ContentLength": obj.get("size", len(obj.get("body", b"")))}), "")

            if op == "head-object":
                key = self._flag_val(op_args, "--key") or ""
                obj = self.s3_objects.get((bucket, key))
                if obj is None:
                    return CmdResult(1, "", f"An error occurred (404): {key}")
                payload: Dict[str, Any] = {
                    "ContentLength": obj.get("size", len(obj.get("body", b""))),
                    "ETag": f'"{obj.get("etag", "head-etag")}"',
                }
                if obj.get("sha256"):
                    payload["ChecksumSHA256"] = obj["sha256"]
                if obj.get("checksum_type"):
                    payload["ChecksumType"] = obj["checksum_type"]
                return CmdResult(0, json.dumps(payload), "")

            if op == "list-objects-v2":
                prefix = self._flag_val(op_args, "--prefix") or ""
                delimiter = self._flag_val(op_args, "--delimiter")
                contents = []
                common_prefixes = set()
                for (b, k), obj in sorted(self.s3_objects.items()):
                    if b != bucket or not k.startswith(prefix):
                        continue
                    tail = k[len(prefix):]
                    if delimiter and delimiter in tail:
                        cp = prefix + tail.split(delimiter, 1)[0] + delimiter
                        common_prefixes.add(cp)
                    else:
                        contents.append(
                            {
                                "Key": k,
                                "Size": obj.get("size", len(obj.get("body", b""))),
                                "ETag": f'"{obj.get("etag", "list-etag")}"',
                                "LastModified": "2026-04-01T00:00:00Z",
                            }
                        )
                resp: Dict[str, Any] = {"IsTruncated": False, "Contents": contents}
                if common_prefixes:
                    resp["CommonPrefixes"] = [{"Prefix": cp} for cp in sorted(common_prefixes)]
                return CmdResult(0, json.dumps(resp), "")

            if op == "copy-object":
                copy_src = self._flag_val(op_args, "--copy-source") or ""
                dst_key = self._flag_val(op_args, "--key") or ""
                if "%3D" in copy_src or "%253D" in copy_src:
                    return CmdResult(1, "", f"An error occurred (NoSuchKey): double-encoded key {copy_src}")
                src_bucket, src_key = copy_src.split("/", 1)
                obj = self.s3_objects.get((src_bucket, src_key))
                if obj is None:
                    return CmdResult(1, "", f"An error occurred (NoSuchKey): {copy_src}")
                sha_val = obj.get("sha256", "mockFullObjectSha256Base64==")
                self.s3_objects[(bucket, dst_key)] = {
                    "body": obj.get("body", b""),
                    "size": obj.get("size", 0),
                    "etag": obj.get("etag", "copy-etag"),
                    "sha256": sha_val,
                    "checksum_type": "FULL_OBJECT",
                }
                self.copied_objects.append(
                    {
                        "method": "s3api_copy_object",
                        "copy_source": copy_src,
                        "dst_bucket": bucket,
                        "dst_key": dst_key,
                        "region": region,
                    }
                )
                return CmdResult(
                    0,
                    json.dumps(
                        {
                            "CopyObjectResult": {
                                "ETag": f'"{obj.get("etag", "copy-etag")}"',
                                "ChecksumSHA256": sha_val,
                            }
                        }
                    ),
                    "",
                )

        if service == "s3" and op == "cp":
            src_uri, dst_uri = op_args[0], op_args[1]
            assert src_uri.startswith("s3://")
            sb, sk = src_uri[5:].split("/", 1)
            obj = self.s3_objects.get((sb, sk))
            if obj is None:
                return CmdResult(1, "", f"fatal error: An error occurred (404): {src_uri}")
            if dst_uri.startswith("s3://"):
                db, dk = dst_uri[5:].split("/", 1)
                self.s3_objects[(db, dk)] = {
                    "body": obj.get("body", b""),
                    "size": obj.get("size", 0),
                    "etag": obj.get("etag", "multipart-etag-64"),
                    "sha256": obj.get("sha256", "mockCompositeSha256==-64"),
                    "checksum_type": obj.get("checksum_type", "COMPOSITE"),
                }
                self.copied_objects.append(
                    {
                        "method": "s3_cp_multipart",
                        "src_uri": src_uri,
                        "dst_bucket": db,
                        "dst_key": dk,
                        "region": region,
                    }
                )
            else:
                Path(dst_uri).parent.mkdir(parents=True, exist_ok=True)
                Path(dst_uri).write_bytes(obj.get("body", b""))
            return CmdResult(0, "", "")

        if service == "savingsplans" and op == "describe-savings-plans":
            return CmdResult(0, json.dumps({"savingsPlans": self.savings_plans}), "")

        if service == "ec2":
            if op == "describe-regions":
                return CmdResult(0, json.dumps(self.ec2_regions), "")
            if op == "describe-reserved-instances":
                return CmdResult(0, json.dumps({"ReservedInstances": self.ec2_ris.get(region or "us-east-1", [])}), "")

        if service == "rds" and op == "describe-reserved-db-instances":
            return CmdResult(0, json.dumps({"ReservedDBInstances": self.rds_ris.get(region or "us-east-1", [])}), "")

        if service == "invoicing" and op == "list-invoice-summaries":
            if self.invoicing_access_denied:
                return CmdResult(1, "", "An error occurred (AccessDeniedException): not authorized")
            flt = json.loads(self._flag_val(op_args, "--filter") or "{}")
            bp = flt.get("BillingPeriod", {})
            ym = f"{int(bp['Year']):04d}-{int(bp['Month']):02d}"
            return CmdResult(0, json.dumps({"InvoiceSummaries": self.invoice_summaries_by_period.get(ym, [])}), "")

        if service == "ce":
            if op == "get-cost-and-usage" and self.ce_usage_handler is not None:
                return self.ce_usage_handler(op_args, region=region)
            if self.ce_commitments_handler is not None:
                return self.ce_commitments_handler(op, op_args, region=region)
            return CmdResult(1, "", f"Unexpected paid CE call: {op}")

        return CmdResult(1, "", f"Unhandled fake aws command: {cmd!r}")


def _invoke_main(argv, runtime=None):
    mod = load_embedded_python(AWS_SCRIPT)
    rt = runtime if runtime is not None else FakeRuntime(now_epoch=FIXED_NOW_EPOCH)
    out_buf = io.StringIO()
    err_buf = io.StringIO()
    with redirect_stdout(out_buf), redirect_stderr(err_buf):
        rc = mod.main(list(argv), rt)
    return rc, out_buf.getvalue(), err_buf.getvalue(), rt


class AwsCollectorBashSmokeTest(unittest.TestCase):
    """Thin black-box bash subprocess smoke tests against scripts/aws_collect.sh."""

    def test_version_flag_outputs_2_0_0_and_exits_zero(self) -> None:
        proc = subprocess.run(
            ["bash", str(AWS_SCRIPT), "--version"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("2.0.0", proc.stdout)
        self.assertIn("aws_collect.sh", proc.stdout)

    def test_help_flag_documents_unified_and_aws_flags(self) -> None:
        proc = subprocess.run(
            ["bash", str(AWS_SCRIPT), "--help"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        for flag in (
            "--months",
            "--start-month",
            "--end-month",
            "--include-current-month",
            "--mode",
            "--dest",
            "--profile",
            "--export-name",
            "--export-kind",
            "--fallback-cost-explorer",
            "--include-ce-commitments",
            "--ce-max-pages",
            "--skip-regional-ri",
            "--regions",
            "--skip-invoice-summaries",
            "--resume",
            "--strict",
            "--dry-run",
            "--non-interactive",
            "--skip-disclaimer",
            "--allow-channel-partner",
            "--version",
        ):
            self.assertIn(flag, proc.stdout)
        self.assertNotIn("PROTOTYPE", proc.stdout.upper())

    def test_legacy_positional_args_exit_2_with_translated_flags(self) -> None:
        proc = subprocess.run(
            ["bash", str(AWS_SCRIPT), "s3://example-bucket/staging", "12"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 2)
        self.assertIn("--dest s3://example-bucket/staging", proc.stderr)
        self.assertIn("--months 12", proc.stderr)

    def test_non_interactive_without_skip_disclaimer_exits_2(self) -> None:
        proc = subprocess.run(
            ["bash", str(AWS_SCRIPT), "--non-interactive", "--dest", "s3://example-bucket/staging"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 2)
        self.assertIn("--skip-disclaimer", proc.stderr)


class AwsCollectorCliSeamTest(unittest.TestCase):
    """CLI validation through the main(argv, runtime) seam."""

    def test_version_and_cli_validation_errors_make_zero_aws_calls(self) -> None:
        rc, out, err, rt = _invoke_main(["--version"])
        self.assertEqual(rc, 0)
        self.assertIn("2.0.0", out)
        self.assertEqual(rt.cmd_calls, [])

        for bad_argv in (
            ["--unknown-flag"],
            ["--months", "0"],
            ["--months", "12", "--start-month", "2024-01"],
            ["--start-month", "2024-13"],
            ["--export-kind", "focus"],
            ["--dest", "gs://wrong-scheme"],
            ["--resume", "s3://example-bucket/run1", "--mode", "direct"],
            ["--non-interactive", "--dry-run"],
            ["my-legacy-export", "36"],
        ):
            rc, _, err, rt = _invoke_main(bad_argv)
            self.assertEqual(rc, 2, f"Expected exit 2 for {bad_argv!r}, got {rc} (err={err!r})")
            self.assertEqual(rt.cmd_calls, [], f"Expected 0 AWS calls for invalid CLI {bad_argv!r}")


class AwsTopologyAndByoS3Test(unittest.TestCase):
    """Control-plane us-east-1 pinning, topology classification, BYO S3 validation, and Channel Partner gate."""

    def _run_dry(self, env: FakeAwsEnvironment, extra_args: Optional[List[str]] = None) -> Tuple[int, Dict[str, Any], str, str, FakeRuntime]:
        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = Path(tmpdir) / "dry_run.json"
            argv = [
                "--dry-run",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "2",
                "--out",
                str(out_path),
            ]
            if extra_args:
                argv.extend(extra_args)
            rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH, env={"AWS_REGION": "ap-southeast-2"})
            rc, out, err, rt = _invoke_main(argv, rt)
            report = json.loads(out_path.read_text(encoding="utf-8")) if out_path.is_file() else {}
            return rc, report, out, err, rt

    def test_pins_control_plane_calls_to_us_east_1_and_classifies_five_topologies(self) -> None:
        cases = [
            (
                "org_management",
                FakeAwsEnvironment(
                    account_id="123456789012",
                    org_response=(0, json.dumps({"Organization": {"Id": "o-mgmt1", "MasterAccountId": "123456789012"}}), ""),
                ),
                False,
                True,
            ),
            (
                "org_member",
                FakeAwsEnvironment(
                    account_id="222222222222",
                    arn="arn:aws:sts::222222222222:assumed-role/ico/session",
                    org_response=(0, json.dumps({"Organization": {"Id": "o-mem1", "MasterAccountId": "123456789012"}}), ""),
                ),
                False,
                True,
            ),
            (
                "standalone_direct",
                FakeAwsEnvironment(
                    account_id="123456789012",
                    org_response=(1, "", "AWSOrganizationsNotInUseException"),
                ),
                False,
                True,
            ),
            (
                "billing_transfer",
                FakeAwsEnvironment(
                    account_id="123456789012",
                    org_response=(1, "", "AWSOrganizationsNotInUseException"),
                    billing_views=[
                        {
                            "arn": "arn:aws:billing::123456789012:billingview/billing-transfer-1",
                            "name": "Transferred",
                            "billingViewType": "BILLING_TRANSFER",
                            "ownerAccountId": "123456789012",
                        }
                    ],
                ),
                False,
                True,
            ),
            (
                "channel_partner_pro_forma",
                FakeAwsEnvironment(
                    account_id="222222222222",
                    arn="arn:aws:sts::222222222222:assumed-role/ico/session",
                    org_response=(0, json.dumps({"Organization": {"Id": "o-cp1", "MasterAccountId": "111111111111"}}), ""),
                    billing_views=[
                        {
                            "arn": "arn:aws:billing::111111111111:billingview/billinggroup-01",
                            "name": "ProForma",
                            "billingViewType": "BILLING_GROUP",
                            "ownerAccountId": "111111111111",
                        }
                    ],
                ),
                True,
                False,
            ),
        ]

        control_plane_services = {"sts", "organizations", "billing", "billingconductor", "bcm-data-exports", "cur"}
        for expected_topology, env, expected_cp, expected_pricing_valid in cases:
            rc, report, _out, err, rt = self._run_dry(env)
            self.assertEqual(rc, 0, f"{expected_topology} failed: {err}")
            assert_valid_manifest_v2(report)
            self.assertEqual(report["scope"]["contract_topology"], expected_topology)
            self.assertEqual(report["scope"]["is_channel_partner"], expected_cp)
            self.assertEqual(report["scope"]["commercial_pricing_valid"], expected_pricing_valid)

            # Verify every control-plane call is pinned to us-east-1 despite AWS_REGION=ap-southeast-2
            for call in rt.cmd_calls:
                _prof, reg, rest = FakeAwsEnvironment._parse_aws_cmd(call.cmd)
                if rest and rest[0] in control_plane_services:
                    self.assertEqual(reg, "us-east-1", f"Expected us-east-1 for {call.cmd}")

    def test_byo_s3_normalizes_null_to_us_east_1_eu_to_eu_west_1_and_empty_versioning_stdout(self) -> None:
        # LocationConstraint: null -> us-east-1 and empty versioning stdout -> {}
        env_null = FakeAwsEnvironment(
            bucket_locations={"example-dest": None},
            bucket_versioning_stdout={"example-dest": ""},
        )
        rc, report, out, err, rt = self._run_dry(env_null)
        self.assertEqual(rc, 0, err)
        self.assertIn("region=us-east-1", out)
        # Ensure get-bucket-versioning was called and handled empty stdout cleanly
        self.assertTrue(
            any("get-bucket-versioning" in c.cmd for c in rt.cmd_calls),
            "Expected s3api get-bucket-versioning check during BYO S3 validation",
        )

        # LocationConstraint: "EU" -> eu-west-1
        env_eu = FakeAwsEnvironment(
            bucket_locations={"example-eu-dest": "EU"},
            bucket_versioning_stdout={"example-eu-dest": ""},
            bucket_encryption={
                "example-eu-dest": {
                    "ServerSideEncryptionConfiguration": {
                        "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]
                    }
                }
            },
            bucket_pab={
                "example-eu-dest": {
                    "PublicAccessBlockConfiguration": {
                        "BlockPublicAcls": True,
                        "IgnorePublicAcls": True,
                        "BlockPublicPolicy": True,
                        "RestrictPublicBuckets": True,
                    }
                }
            },
            bucket_policies={"example-eu-dest": json.dumps({"Statement": []})},
        )
        rc, report, out, err, rt = self._run_dry(env_eu, ["--dest", "s3://example-eu-dest/staging"])
        self.assertEqual(rc, 0, err)
        self.assertIn("region=eu-west-1", out)
        # Subsequent bucket inspection calls use normalized eu-west-1
        pab_calls = [c for c in rt.cmd_calls if "get-public-access-block" in c.cmd]
        self.assertEqual(len(pab_calls), 1)
        _prof, pab_region, _rest = FakeAwsEnvironment._parse_aws_cmd(pab_calls[0].cmd)
        self.assertEqual(pab_region, "eu-west-1")
        # Missing TLS deny policy produces warning in dry-run report
        self.assertTrue(any("SecureTransport" in w for w in report.get("preflight_warnings", [])))

    def test_channel_partner_gate_exits_2_without_flag_and_records_critical_limitation_when_allowed(self) -> None:
        cp_env = FakeAwsEnvironment(
            account_id="222222222222",
            arn="arn:aws:sts::222222222222:assumed-role/ico/session",
            org_response=(0, json.dumps({"Organization": {"Id": "o-cp1", "MasterAccountId": "111111111111"}}), ""),
            billing_views=[
                {
                    "arn": "arn:aws:billing::111111111111:billingview/billinggroup-01",
                    "name": "ProForma",
                    "billingViewType": "BILLING_GROUP",
                    "ownerAccountId": "111111111111",
                }
            ],
        )
        # Non-interactive without --allow-channel-partner -> exit 2
        rt_blocked = FakeRuntime(cmd_handler=cp_env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "1",
            ],
            rt_blocked,
        )
        self.assertEqual(rc, 2)
        self.assertIn("--allow-channel-partner", err)

        # Interactive TTY user refuses Channel Partner confirmation -> exit 2
        rt_declined = FakeRuntime(
            cmd_handler=cp_env.handle,
            now_epoch=FIXED_NOW_EPOCH,
            tty=True,
            prompt_responses=["n"],
        )
        rc, _out, _err, _ = _invoke_main(
            [
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "1",
            ],
            rt_declined,
        )
        self.assertEqual(rc, 2)

        # With --allow-channel-partner -> proceeds, writes valid manifest with critical limitation & partial status
        rt_allowed = FakeRuntime(cmd_handler=cp_env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--allow-channel-partner",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-cp-1",
                "--months",
                "1",
            ],
            rt_allowed,
        )
        self.assertEqual(rc, 0, err)
        manifest = json.loads(cp_env.uploaded_objects[("example-dest", "staging/run-cp-1/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "partial")
        self.assertTrue(manifest["scope"]["is_channel_partner"])
        self.assertFalse(manifest["scope"]["commercial_pricing_valid"])
        cp_lims = [l for l in manifest["limitations"] if l["code"] == "AWS_CHANNEL_PARTNER_PRO_FORMA"]
        self.assertEqual(len(cp_lims), 1)
        self.assertEqual(cp_lims[0]["severity"], "critical")
        self.assertEqual(cp_lims[0]["doc_anchor"], "aws-channel-partner")


def _make_cur2_export(
    name: str = "ico-cur2",
    bucket: str = "example-cur-bucket",
    prefix: str = "cur2",
    region: str = "us-east-1",
    include_resources: str = "TRUE",
    include_manual_discount_compat: str = "FALSE",
    billing_view_arn: str = "arn:aws:billing::123456789012:billingview/primary",
    executions: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    arn = f"arn:aws:bcm-data-exports:us-east-1:123456789012:export/{name}-00000000-0000-0000-0000-000000000000"
    table_cfg: Dict[str, str] = {
        "TIME_GRANULARITY": "HOURLY",
        "INCLUDE_RESOURCES": include_resources,
        "INCLUDE_SPLIT_COST_ALLOCATION_DATA": "FALSE",
        "INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY": include_manual_discount_compat,
    }
    if billing_view_arn:
        table_cfg["BILLING_VIEW_ARN"] = billing_view_arn
    return {
        "name": name,
        "arn": arn,
        "status": {"StatusCode": "HEALTHY"},
        "executions": executions if executions is not None else [{"ExecutionId": "exec-1", "ExecutionStatus": {"StatusCode": "DELIVERY_SUCCESS"}}],
        "export": {
            "Name": name,
            "DataQuery": {
                "QueryStatement": "SELECT * FROM COST_AND_USAGE_REPORT",
                "TableConfigurations": {"COST_AND_USAGE_REPORT": table_cfg},
            },
            "DestinationConfigurations": {
                "S3Destination": {
                    "S3Bucket": bucket,
                    "S3BucketOwner": "123456789012",
                    "S3Prefix": prefix,
                    "S3Region": region,
                    "S3OutputConfigurations": {
                        "OutputType": "CUSTOM",
                        "Format": "PARQUET",
                        "Compression": "PARQUET",
                        "Overwrite": "OVERWRITE_REPORT",
                    },
                }
            },
        },
    }


def _add_cur2_period(
    s3_objects: Dict[Tuple[str, str], Dict[str, Any]],
    bucket: str,
    prefix: str,
    export_name: str,
    ym: str,
    active_files: List[Dict[str, Any]],
    orphan_files: Optional[List[str]] = None,
) -> None:
    data_files = []
    for f in active_files:
        key = f"{prefix}/{export_name}/data/BILLING_PERIOD={ym}/{f['name']}"
        s3_objects[(bucket, key)] = {
            "body": f.get("body", b"PAR1fake"),
            "size": f["size"],
            "etag": f.get("etag", "etag-active"),
            "sha256": f.get("sha256", "activeSha256Base64=="),
            "checksum_type": f.get("checksum_type", "FULL_OBJECT"),
        }
        data_files.append(f"s3://{bucket}/{key}" if f.get("as_uri", False) else key)

    for orphan_name in orphan_files or []:
        okey = f"{prefix}/{export_name}/data/BILLING_PERIOD={ym}/{orphan_name}"
        s3_objects[(bucket, okey)] = {
            "body": b"ORPHAN",
            "size": 999,
            "etag": "etag-orphan",
        }

    manifest_key = f"{prefix}/{export_name}/metadata/BILLING_PERIOD={ym}/{export_name}-Manifest.json"
    manifest_payload = json.dumps(
        {
            "executionId": f"exec-{ym}",
            "assemblyId": f"asm-{ym}",
            "dataFiles": data_files,
            "columns": [{"name": "line_item_unblended_cost", "type": "DOUBLE"}],
        }
    ).encode("utf-8")
    s3_objects[(bucket, manifest_key)] = {
        "body": manifest_payload,
        "size": len(manifest_payload),
        "etag": f"etag-manifest-{ym}",
    }


class AwsCurExtractionAndResumeTest(unittest.TestCase):
    """Manifest-first CUR 2.0 / Legacy CUR copy, orphan exclusion, >=5GB branching, flags, backfill, and --resume."""

    def test_manifest_first_copy_excludes_orphans_uses_unencoded_copy_source_and_branches_5gb_multipart(self) -> None:
        five_gb = 5 * 1024 * 1024 * 1024
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-02",
            active_files=[
                {
                    "name": "ico-cur2-00001.snappy.parquet",
                    "size": 1024 * 1024,  # 1 MB (< 5 GB)
                    "etag": "etag-small",
                    "sha256": "smallFullSha256==",
                },
                {
                    "name": "ico-cur2-00002.snappy.parquet",
                    "size": five_gb + 100 * 1024 * 1024,  # 5.1 GB (>= 5 GB)
                    "etag": "etag-large-64",
                    "sha256": "largeCompositeSha256==-64",
                    "checksum_type": "COMPOSITE",
                },
            ],
            orphan_files=["stale-create-new-report-orphan.snappy.parquet"],
        )
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[
                {
                    "name": "ico-cur2-00001.snappy.parquet",
                    "size": 2048,
                    "etag": "etag-mar",
                    "sha256": "marFullSha256==",
                    "as_uri": True,
                }
            ],
        )

        env = FakeAwsEnvironment(
            cur2_exports=[_make_cur2_export()],
            s3_objects=s3_objects,
        )
        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-cur2-1",
                "--months",
                "2",
                "--strict",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)

        # Verify manifest v2 validity & canonical schema_profile
        manifest = json.loads(env.uploaded_objects[("example-dest", "staging/run-cur2-1/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "complete")
        self.assertEqual(manifest["tool"]["version"], "2.0.0")
        self.assertEqual(manifest["actual_coverage"]["covered_months"], ["2026-02", "2026-03"])
        self.assertEqual(manifest["actual_coverage"]["missing_months"], [])

        cur_ds = next(d for d in manifest["datasets"] if d["schema_profile"] == "aws.cur2.v1")
        self.assertEqual(cur_ds["file_count"], 3)
        paths = [f["path"] for f in cur_ds["files"]]
        self.assertFalse(any("orphan" in p for p in paths), f"Orphan leaked into manifest: {paths}")

        # Verify unencoded --copy-source for < 5 GB copies and multipart branching for >= 5 GB
        single_copies = [c for c in env.copied_objects if c["method"] == "s3api_copy_object"]
        multipart_copies = [c for c in env.copied_objects if c["method"] == "s3_cp_multipart"]
        self.assertEqual(len(single_copies), 2)
        self.assertEqual(len(multipart_copies), 1)
        for sc in single_copies:
            self.assertIn("BILLING_PERIOD=2026-", sc["copy_source"])
            self.assertNotIn("%3D", sc["copy_source"])

        by_name = {Path(f["path"]).name + "@" + f["period"]: f for f in cur_ds["files"]}
        self.assertEqual(
            by_name["ico-cur2-00001.snappy.parquet@2026-02"]["checksum"],
            {"algorithm": "sha256_full_object", "value": "smallFullSha256=="},
        )
        self.assertEqual(
            by_name["ico-cur2-00002.snappy.parquet@2026-02"]["checksum"],
            {"algorithm": "sha256_composite", "value": "largeCompositeSha256==-64"},
        )

    def test_cur2_flags_missing_months_initial_delivery_pending_and_backfill_checklist(self) -> None:
        # Case A: Existing CUR 2.0 with INCLUDE_RESOURCES=FALSE, INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY=TRUE,
        # and only 1 of 3 requested months present -> emits warnings, coverage_gaps, backfill_checklist.txt, --strict exit 2.
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[{"name": "part-0001.snappy.parquet", "size": 1024}],
        )
        env = FakeAwsEnvironment(
            cur2_exports=[
                _make_cur2_export(
                    include_resources="FALSE",
                    include_manual_discount_compat="TRUE",
                )
            ],
            s3_objects=s3_objects,
        )
        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-gap-1",
                "--months",
                "3",
                "--strict",
            ],
            rt,
        )
        self.assertEqual(rc, 2)
        manifest = json.loads(env.uploaded_objects[("example-dest", "staging/run-gap-1/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "partial")
        codes = {l["code"] for l in manifest["limitations"]}
        self.assertIn("AWS_CUR_NO_RESOURCES", codes)
        self.assertIn("AWS_CUR_MANUAL_DISCOUNT_COMPAT", codes)
        self.assertIn("AWS_CUR_MISSING_MONTHS", codes)
        self.assertEqual(manifest["actual_coverage"]["missing_months"], ["2026-01", "2026-02"])

        checklist = env.uploaded_objects[("example-dest", "staging/run-gap-1/backfill_checklist.txt")].decode("utf-8")
        self.assertIn("123456789012", checklist)
        self.assertIn("2026-01 through 2026-02", checklist)
        self.assertIn("ico-cur2", checklist)

        # Case B: Newly created CUR 2.0 with 0 executions and 0 S3 partitions -> AWS_CUR_INITIAL_DELIVERY_PENDING
        env_pending = FakeAwsEnvironment(
            cur2_exports=[_make_cur2_export(executions=[])],
            s3_objects={},
        )
        rt_pending = FakeRuntime(cmd_handler=env_pending.handle, now_epoch=FIXED_NOW_EPOCH)
        rc_p, _out, err_p, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-pending-1",
                "--months",
                "2",
            ],
            rt_pending,
        )
        self.assertEqual(rc_p, 0, err_p)
        m_pending = json.loads(
            env_pending.uploaded_objects[("example-dest", "staging/run-pending-1/manifest.json")].decode("utf-8")
        )
        assert_valid_manifest_v2(m_pending)
        self.assertIn("AWS_CUR_INITIAL_DELIVERY_PENDING", {l["code"] for l in m_pending["limitations"]})

    def test_legacy_cur_extraction_emits_canonical_aws_cur_legacy_v1_profile(self) -> None:
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        active_key = "legacy/my-legacy-cur/20260301-20260401/asm-1/my-legacy-cur-00001.parquet"
        orphan_key = "legacy/my-legacy-cur/20260301-20260401/asm-old/my-legacy-cur-00001.parquet"
        s3_objects[("example-legacy-bucket", active_key)] = {
            "body": b"PAR1leg",
            "size": 4096,
            "etag": "etag-leg",
            "sha256": "legFullSha256==",
        }
        s3_objects[("example-legacy-bucket", orphan_key)] = {
            "body": b"ORPHAN",
            "size": 4096,
            "etag": "etag-orphan",
        }
        m_bytes = json.dumps({"assemblyId": "asm-1", "reportKeys": [active_key]}).encode("utf-8")
        s3_objects[("example-legacy-bucket", "legacy/my-legacy-cur/20260301-20260401/my-legacy-cur-Manifest.json")] = {
            "body": m_bytes,
            "size": len(m_bytes),
            "etag": "etag-m",
        }

        env = FakeAwsEnvironment(
            legacy_curs=[
                {
                    "ReportName": "my-legacy-cur",
                    "TimeUnit": "HOURLY",
                    "Format": "Parquet",
                    "Compression": "Parquet",
                    "S3Bucket": "example-legacy-bucket",
                    "S3Prefix": "legacy",
                    "S3Region": "us-east-1",
                    "ReportVersioning": "CREATE_NEW_REPORT",
                    "AdditionalSchemaElements": ["RESOURCES"],
                }
            ],
            s3_objects=s3_objects,
        )
        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--export-kind",
                "legacy_cur",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-legacy-1",
                "--months",
                "1",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        manifest = json.loads(env.uploaded_objects[("example-dest", "staging/run-legacy-1/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        leg_ds = next(d for d in manifest["datasets"] if d["schema_profile"] == "aws.cur_legacy.v1")
        self.assertEqual(leg_ds["file_count"], 1)
        self.assertEqual(len(env.copied_objects), 1)
        self.assertNotIn("asm-old", env.copied_objects[0]["copy_source"])

    def test_resume_skips_completed_periods_from_remote_checkpoint(self) -> None:
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-02",
            active_files=[{"name": "feb.snappy.parquet", "size": 1000, "sha256": "febSha=="}],
        )
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[{"name": "mar.snappy.parquet", "size": 2000, "sha256": "marSha=="}],
        )
        # Pre-seed remote checkpoint.json marking 2026-02 already complete
        existing_ckpt = json.dumps(
            {
                "schema_version": "2.0",
                "run_id": "run-res-1",
                "started_at": "2026-04-15T11:00:00Z",
                "completed_periods": {
                    "2026-02": [
                        {
                            "path": "datasets/cur2/period=2026-02/feb.snappy.parquet",
                            "period": "2026-02",
                            "bytes": 1000,
                            "row_count": None,
                            "checksum": {"algorithm": "sha256_full_object", "value": "febSha=="},
                        }
                    ]
                },
            }
        ).encode("utf-8")
        s3_objects[("example-dest", "staging/run-res-1/checkpoint.json")] = {
            "body": existing_ckpt,
            "size": len(existing_ckpt),
            "etag": "ckpt-etag",
        }

        env = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_objects)
        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--resume",
                "s3://example-dest/staging/run-res-1",
                "--months",
                "2",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        # Only 2026-03 should have been copied; 2026-02 skipped from checkpoint!
        self.assertEqual(len(env.copied_objects), 1)
        self.assertIn("BILLING_PERIOD=2026-03", env.copied_objects[0]["copy_source"])

        manifest = json.loads(env.uploaded_objects[("example-dest", "staging/run-res-1/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "complete")
        self.assertEqual(manifest["actual_coverage"]["covered_months"], ["2026-02", "2026-03"])
        cur_ds = next(d for d in manifest["datasets"] if d["schema_profile"] == "aws.cur2.v1")
        self.assertEqual(cur_ds["file_count"], 2)


class AwsDirectModeGateTest(unittest.TestCase):
    """Pre-flight 500 MB and 2x free-disk direct fallback gates plus local download."""

    def test_direct_mode_refuses_over_500mb_or_under_2x_free_disk_and_succeeds_within_bounds(self) -> None:
        # 1. > 500 MB refused with exit 2 and BYO S3 snippet
        s3_over = {}
        _add_cur2_period(
            s3_over,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[{"name": "big.snappy.parquet", "size": 550 * 1024 * 1024, "body": b"PAR1big"}],
        )
        env_over = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_over)
        with tempfile.TemporaryDirectory() as tmpdir:
            rt = FakeRuntime(
                cmd_handler=env_over.handle,
                now_epoch=FIXED_NOW_EPOCH,
                disk_free_bytes=10 * 1024 * 1024 * 1024,
            )
            rc, out, err, _ = _invoke_main(
                [
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                    "--mode",
                    "direct",
                    "--out",
                    tmpdir,
                    "--months",
                    "1",
                ],
                rt,
            )
            self.assertEqual(rc, 2)
            self.assertIn("500.00 MB", err)
            self.assertIn("create-bucket", out)

        # 2. <= 500 MB but free disk < 2x dataset size -> refused with exit 2
        s3_tight = {}
        _add_cur2_period(
            s3_tight,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[{"name": "med.snappy.parquet", "size": 200 * 1024 * 1024, "body": b"PAR1med"}],
        )
        env_tight = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_tight)
        with tempfile.TemporaryDirectory() as tmpdir:
            rt_tight = FakeRuntime(
                cmd_handler=env_tight.handle,
                now_epoch=FIXED_NOW_EPOCH,
                disk_free_bytes=350 * 1024 * 1024,  # < 400 MB (2x 200 MB)
            )
            rc, _out, err, _ = _invoke_main(
                [
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                    "--mode",
                    "direct",
                    "--out",
                    tmpdir,
                    "--months",
                    "1",
                ],
                rt_tight,
            )
            self.assertEqual(rc, 2)
            self.assertIn("2x", err)

        # 3. Within bounds (or --force-direct) -> downloads locally with sha256 checksum & valid manifest.json
        s3_small = {}
        _add_cur2_period(
            s3_small,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[{"name": "small.snappy.parquet", "size": 1024, "body": b"PAR1smalldata"}],
        )
        env_small = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_small)
        with tempfile.TemporaryDirectory() as tmpdir:
            rt_ok = FakeRuntime(
                cmd_handler=env_small.handle,
                now_epoch=FIXED_NOW_EPOCH,
                disk_free_bytes=1024 * 1024 * 1024,
            )
            rc, _out, err, _ = _invoke_main(
                [
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                    "--mode",
                    "direct",
                    "--out",
                    tmpdir,
                    "--months",
                    "1",
                ],
                rt_ok,
            )
            self.assertEqual(rc, 0, err)
            manifest = json.loads((Path(tmpdir) / "manifest.json").read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertEqual(manifest["tool"]["mode"], "direct")
            self.assertEqual(manifest["status"], "complete")
            cur_ds = next(d for d in manifest["datasets"] if d["schema_profile"] == "aws.cur2.v1")
            self.assertEqual(cur_ds["file_count"], 1)
            self.assertEqual(cur_ds["files"][0]["checksum"]["algorithm"], "sha256")
            self.assertTrue((Path(tmpdir) / cur_ds["files"][0]["path"]).is_file())


class AwsSupplementsAndCostExplorerTest(unittest.TestCase):
    """Free invoice summaries + commitment inventory by default; zero paid CE by default; opt-in CE guardrails."""

    def test_default_run_collects_free_invoices_and_commitments_with_zero_paid_ce_calls(self) -> None:
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[{"name": "part-1.snappy.parquet", "size": 512}],
        )
        env = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_objects)
        env.savings_plans = [{"savingsPlanId": "sp-0001", "state": "active", "commitment": "10.0"}]
        env.ec2_regions = ["us-east-1", "eu-west-1"]
        env.ec2_ris = {
            "us-east-1": [{"ReservedInstancesId": "ri-ec2-1", "State": "active"}],
            "eu-west-1": [],
        }
        env.rds_ris = {
            "us-east-1": [],
            "eu-west-1": [{"ReservedDBInstanceId": "ri-rds-1", "State": "active"}],
        }
        env.invoice_summaries_by_period = {
            "2026-03": [
                {
                    "InvoiceId": "INV-2026-03-001",
                    "InvoiceType": "INVOICE",
                    "BillType": "Anniversary",
                    "IssuedDate": "2026-04-02T00:00:00Z",
                    "Entity": {"InvoicingEntity": "Amazon Web Services, Inc.", "BillingEntity": "AWS"},
                    "BaseCurrencyAmount": {
                        "CurrencyCode": "USD",
                        "TotalAmount": "12345.67",
                        "TotalAmountBeforeTax": "11000.00",
                        "AmountBreakdown": {
                            "SubTotalAmount": "12000.00",
                            "Discounts": {"TotalAmount": "-1000.00"},
                            "Taxes": {"TotalAmount": "1345.67"},
                            "Fees": {"TotalAmount": "0.00"},
                        },
                    },
                    "TaxCurrencyAmount": {
                        "CurrencyCode": "BRL",
                        "TotalAmount": "61728.35",
                        "CurrencyExchangeDetails": {
                            "SourceCurrencyCode": "USD",
                            "TargetCurrencyCode": "BRL",
                            "Rate": "5.0000",
                        },
                    },
                }
            ]
        }

        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-free-1",
                "--months",
                "1",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)

        # ZERO paid Cost Explorer calls by default
        ce_calls = [c for c in rt.cmd_calls if FakeAwsEnvironment._parse_aws_cmd(c.cmd)[2][:1] == ["ce"]]
        self.assertEqual(ce_calls, [], f"Expected 0 paid CE calls by default, got {ce_calls}")

        # Control-plane invoicing and savingsplans pinned to us-east-1
        for call in rt.cmd_calls:
            _p, reg, rest = FakeAwsEnvironment._parse_aws_cmd(call.cmd)
            if rest and rest[0] in ("invoicing", "savingsplans"):
                self.assertEqual(reg, "us-east-1", f"Expected us-east-1 for {call.cmd}")

        manifest = json.loads(env.uploaded_objects[("example-dest", "staging/run-free-1/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["tool"]["ce_api_requests_count"], 0)
        self.assertEqual(manifest["status"], "complete")

        # Verify commitment_inventory dataset
        ci_ds = next(d for d in manifest["datasets"] if d["schema_profile"] == "aws.commitment.inventory.v2")
        self.assertEqual(ci_ds["kind"], "commitments")
        self.assertIsNone(ci_ds["billing_basis"])
        self.assertEqual(ci_ds["row_count"], 3)

        # Verify invoice_summaries dataset & control_totals with FX
        inv_ds = next(d for d in manifest["datasets"] if d["schema_profile"] == "aws.invoicing.summaries.v2")
        self.assertEqual(inv_ds["kind"], "invoicing")
        self.assertEqual(inv_ds["billing_basis"], "invoice")
        self.assertTrue(inv_ds["invoice_reconcilable"])
        self.assertEqual(inv_ds["row_count"], 1)
        self.assertIsNotNone(manifest["control_totals"])
        self.assertEqual(manifest["control_totals"]["2026-03"][0]["invoice_id"], "INV-2026-03-001")
        self.assertEqual(manifest["control_totals"]["2026-03"][0]["fx_rate"], "5.0000")

    def test_missing_cur_datafiles_never_checkpointed_marks_partial_with_gap_and_retried_on_resume(self) -> None:
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-02",
            active_files=[{"name": "part-1.snappy.parquet", "size": 512}],
        )
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[
                {"name": "part-1.snappy.parquet", "size": 512},
                {"name": "part-2.snappy.parquet", "size": 768},
            ],
        )
        # Delete one dataFiles[] object from S3 while keeping it listed in the CUR 2.0 manifest
        missing_key = "cur2/ico-cur2/data/BILLING_PERIOD=2026-03/part-2.snappy.parquet"
        saved_obj = s3_objects.pop(("example-cur-bucket", missing_key))

        env = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_objects)
        env.invoicing_access_denied = True
        rt1 = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        run_id = "run-missing-datafile"
        rc1, _out1, err1, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                run_id,
                "--months",
                "2",
                "--skip-regional-ri",
            ],
            rt1,
        )
        self.assertEqual(rc1, 0, err1)
        cp = json.loads(env.uploaded_objects[("example-dest", f"staging/{run_id}/checkpoint.json")].decode("utf-8"))
        self.assertIn("2026-02", cp.get("completed_periods", {}))
        self.assertNotIn(
            "2026-03",
            cp.get("completed_periods", {}),
            "Period with missing dataFiles[] object must NEVER be checkpointed as completed",
        )

        m1 = json.loads(env.uploaded_objects[("example-dest", f"staging/{run_id}/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(m1)
        self.assertEqual(m1["status"], "partial")
        cur_ds1 = next(d for d in m1["datasets"] if d["name"] == "cur2")
        self.assertEqual(cur_ds1["status"], "partial")
        self.assertEqual(m1["actual_coverage"]["covered_months"], ["2026-02"])
        self.assertEqual(m1["actual_coverage"]["missing_months"], ["2026-03"])
        gaps = [g for g in m1["coverage_gaps"] if g["dataset"] == "cur2"]
        self.assertTrue(gaps)
        self.assertIn("2026-03", gaps[0]["missing_months"])
        self.assertIn("AWS_CUR_MISSING_MONTHS", {lim["code"] for lim in m1["limitations"]})

        # Restore the missing S3 object and --resume: 2026-03 must be retried and complete
        env.s3_objects[("example-cur-bucket", missing_key)] = saved_obj
        rt2 = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc2, _out2, err2, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--resume",
                f"s3://example-dest/staging/{run_id}",
                "--months",
                "2",
                "--skip-regional-ri",
            ],
            rt2,
        )
        self.assertEqual(rc2, 0, err2)
        m2 = json.loads(env.uploaded_objects[("example-dest", f"staging/{run_id}/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(m2)
        self.assertEqual(m2["status"], "complete")
        self.assertEqual(m2["actual_coverage"]["covered_months"], ["2026-02", "2026-03"])
        for ds in m2["datasets"]:
            for fobj in ds["files"]:
                self.assertIsNotNone(fobj["period"], f"Dataset {ds['name']} file must have non-null YYYY-MM period")
                self.assertRegex(fobj["period"], r"^\d{4}-(0[1-9]|1[0-2])$")
        ci_ds = next(d for d in m2["datasets"] if d["name"] == "commitment_inventory")
        self.assertEqual(ci_ds["files"][0]["period"], "2026-04")

    def test_invoicing_access_denied_degrades_gracefully_with_canonical_limitation(self) -> None:
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "ico-cur2",
            "2026-03",
            active_files=[{"name": "part-1.snappy.parquet", "size": 512}],
        )
        env = FakeAwsEnvironment(cur2_exports=[_make_cur2_export()], s3_objects=s3_objects)
        env.invoicing_access_denied = True
        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-inv-denied",
                "--months",
                "1",
                "--skip-regional-ri",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        manifest = json.loads(
            env.uploaded_objects[("example-dest", "staging/run-inv-denied/manifest.json")].decode("utf-8")
        )
        assert_valid_manifest_v2(manifest)
        self.assertIsNone(manifest["control_totals"])
        inv_lims = [l for l in manifest["limitations"] if l["code"] == "AWS_INVOICING_API_ACCESS_DENIED"]
        self.assertEqual(len(inv_lims), 1)
        self.assertEqual(inv_lims[0]["doc_anchor"], "aws-invoicing-api")
        # Regional RI calls skipped when --skip-regional-ri is passed
        self.assertFalse(any("describe-reserved-instances" in c.cmd for c in rt.cmd_calls))

    def test_opt_in_ce_fallback_clamps_14m_validation_exception_and_handles_sp_data_unavailable(self) -> None:
        import gzip as _gzip

        env = FakeAwsEnvironment(cur2_exports=[], s3_objects={})
        seen_ce_usage_periods: List[str] = []

        def ce_usage_handler(op_args: List[str], region: Optional[str] = None) -> CmdResult:
            self.assertEqual(region, "us-east-1")
            tp = FakeAwsEnvironment._flag_val(op_args, "--time-period") or ""
            seen_ce_usage_periods.append(tp)
            # First call for 36m fails with exact AWS 14-month multi-year ValidationException
            if tp.startswith("Start=2023-"):
                return CmdResult(
                    1,
                    "",
                    "An error occurred (ValidationException): You haven't enabled historical data beyond 14 months.",
                )
            return CmdResult(
                0,
                json.dumps(
                    {
                        "ResultsByTime": [
                            {
                                "TimePeriod": {"Start": "2026-03-01", "End": "2026-04-01"},
                                "Estimated": False,
                                "Groups": [
                                    {
                                        "Keys": ["Amazon EC2", "123456789012"],
                                        "Metrics": {
                                            "UnblendedCost": {"Amount": "100.50", "Unit": "USD"},
                                            "NetUnblendedCost": {"Amount": "95.00", "Unit": "USD"},
                                            "AmortizedCost": {"Amount": "98.00", "Unit": "USD"},
                                            "NetAmortizedCost": {"Amount": "92.50", "Unit": "USD"},
                                            "UsageQuantity": {"Amount": "720", "Unit": "N/A"},
                                        },
                                    }
                                ],
                            }
                        ]
                    }
                ),
                "",
            )

        def ce_commitments_handler(op: str, op_args: List[str], region: Optional[str] = None) -> CmdResult:
            self.assertEqual(region, "us-east-1")
            if "savings-plans" in op:
                return CmdResult(
                    1,
                    "",
                    "An error occurred (DataUnavailableException) when calling the GetSavingsPlansUtilization operation",
                )
            return CmdResult(0, json.dumps({"UtilizationsByTime": []}), "")

        env.ce_usage_handler = ce_usage_handler
        env.ce_commitments_handler = ce_commitments_handler

        rt = FakeRuntime(cmd_handler=env.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-ce-1",
                "--months",
                "36",
                "--fallback-cost-explorer",
                "--include-ce-commitments",
                "--skip-invoice-summaries",
                "--regions",
                "us-east-1",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        # Cost estimate displayed
        self.assertIn("$0.01", out)
        # Clamped from 36m (2023-04-01) to 13m lookback (2025-03-01)
        self.assertEqual(len(seen_ce_usage_periods), 2)
        self.assertTrue(seen_ce_usage_periods[0].startswith("Start=2023-04-01"))
        self.assertTrue(seen_ce_usage_periods[1].startswith("Start=2025-03-01"))

        manifest = json.loads(env.uploaded_objects[("example-dest", "staging/run-ce-1/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(manifest)

        # Verify canonical CE datasets & invoice_reconcilable: False
        ce_u_ds = next(d for d in manifest["datasets"] if d["schema_profile"] == "aws.ce.monthly_fallback.v2")
        self.assertFalse(ce_u_ds["invoice_reconcilable"])
        self.assertEqual(ce_u_ds["billing_basis"], "directional")
        self.assertEqual(ce_u_ds["kind"], "usage")
        self.assertEqual(ce_u_ds["row_count"], 1)

        ce_c_ds = next(d for d in manifest["datasets"] if d["schema_profile"] == "aws.ce.commitments_13m.v2")
        self.assertFalse(ce_c_ds["invoice_reconcilable"])
        self.assertEqual(ce_c_ds["billing_basis"], "directional")
        self.assertEqual(ce_c_ds["kind"], "commitments")
        self.assertEqual(ce_c_ds["status"], "complete")

        # Verify SP DataUnavailableException recorded as status="no_data" (not error)
        ce_c_raw = env.uploaded_objects[
            ("example-dest", "staging/run-ce-1/datasets/ce_commitments_13m/ce_commitments_13m.jsonl.gz")
        ]
        ce_c_lines = [json.loads(line) for line in _gzip.decompress(ce_c_raw).decode("utf-8").splitlines() if line]
        sp_recs = [r for r in ce_c_lines if "savings_plans" in r["api"]]
        self.assertEqual(len(sp_recs), 3)
        self.assertTrue(all(r["status"] == "no_data" for r in sp_recs))

        lim_codes = {l["code"] for l in manifest["limitations"]}
        self.assertIn("AWS_CE_MULTIYEAR_NOT_ENABLED", lim_codes)
        self.assertIn("AWS_CE_DIRECTIONAL_ONLY", lim_codes)
        self.assertIn("AWS_CE_COMMITMENTS_13M_CAP", lim_codes)
        self.assertGreater(manifest["tool"]["ce_api_requests_count"], 0)

    def test_billing_view_arn_inspection_profile_forwarding_ce_max_pages_and_canonical_registry_parity(self) -> None:
        # 1. CUR 2.0 BILLING_VIEW_ARN pointing to billinggroup triggers Channel Partner gate even if billing views API returns empty
        s3_objects: Dict[Tuple[str, str], Dict[str, Any]] = {}
        _add_cur2_period(
            s3_objects,
            "example-cur-bucket",
            "cur2",
            "proforma-cur2",
            "2026-03",
            active_files=[{"name": "p1.snappy.parquet", "size": 256}],
        )
        env_bv = FakeAwsEnvironment(
            billing_views=[],
            cur2_exports=[
                _make_cur2_export(
                    name="proforma-cur2",
                    billing_view_arn="arn:aws:billing::111111111111:billingview/billinggroup-01",
                )
            ],
            s3_objects=s3_objects,
        )
        rt_bv = FakeRuntime(cmd_handler=env_bv.handle, now_epoch=FIXED_NOW_EPOCH)
        rc, _out, err, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--profile",
                "finops-ro",
                "--export-name",
                "proforma-cur2",
                "--dest",
                "s3://example-dest/staging",
                "--months",
                "1",
            ],
            rt_bv,
        )
        self.assertEqual(rc, 2)
        self.assertIn("--allow-channel-partner", err)
        # Verify --profile finops-ro was forwarded to AWS CLI calls
        self.assertTrue(
            all(FakeAwsEnvironment._parse_aws_cmd(c.cmd)[0] == "finops-ro" for c in rt_bv.cmd_calls),
            "Expected --profile finops-ro on every aws CLI call",
        )

        # 2. --ce-max-pages strictly bounds paginated CE requests
        env_cap = FakeAwsEnvironment(cur2_exports=[], s3_objects={})
        ce_page_counter = {"n": 0}

        def infinite_ce_pages(_op_args: List[str], region: Optional[str] = None) -> CmdResult:
            ce_page_counter["n"] += 1
            return CmdResult(
                0,
                json.dumps(
                    {
                        "ResultsByTime": [],
                        "NextPageToken": f"tok-{ce_page_counter['n']}",
                    }
                ),
                "",
            )

        env_cap.ce_usage_handler = infinite_ce_pages
        rt_cap = FakeRuntime(cmd_handler=env_cap.handle, now_epoch=FIXED_NOW_EPOCH)
        rc_cap, _out, err_cap, _ = _invoke_main(
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--dest",
                "s3://example-dest/staging",
                "--run-id",
                "run-ce-cap",
                "--months",
                "1",
                "--fallback-cost-explorer",
                "--ce-max-pages",
                "3",
                "--skip-invoice-summaries",
                "--skip-regional-ri",
            ],
            rt_cap,
        )
        self.assertEqual(rc_cap, 0, err_cap)
        self.assertEqual(ce_page_counter["n"], 3)
        m_cap = json.loads(env_cap.uploaded_objects[("example-dest", "staging/run-ce-cap/manifest.json")].decode("utf-8"))
        assert_valid_manifest_v2(m_cap)
        self.assertEqual(m_cap["tool"]["ce_api_requests_count"], 3)

        # 3. Static contract: embedded Python references all 6 canonical aws.* schema profiles,
        # all 14 AWS_* limitation codes, and zero "LIMITATIONS.md#" prefixed anchors.
        src = extract_embedded_python(AWS_SCRIPT)
        self.assertNotIn("LIMITATIONS.md#", src)
        for profile in SCHEMA_PROFILES_BY_HYPERSCALER["aws"]:
            self.assertIn(f'"{profile}"', src, f"Missing canonical schema_profile {profile!r} in aws_collect.sh")
        aws_specs = [spec for spec in LIMITATION_REGISTRY.values() if spec.hyperscaler == "aws"]
        self.assertEqual(len(aws_specs), 14)
        for spec in aws_specs:
            self.assertIn(f'"{spec.code}"', src, f"Missing canonical limitation code {spec.code!r}")
            self.assertIn(f'"{spec.doc_anchor}"', src, f"Missing bare doc_anchor {spec.doc_anchor!r}")
            self.assertIn(spec.doc_anchor, ALL_DOC_ANCHORS)


if __name__ == "__main__":
    unittest.main()
