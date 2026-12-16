#!/usr/bin/env python3
"""Provision and verify the isolated Cloudflare R2 staging bucket: outland-35state-staging.

Safety invariants:
- Hardcoded bucket name: ONLY 'outland-35state-staging' (refuses any other bucket).
- Region: WNAM, Storage Class: Standard.
- Adds 14-day lifecycle expiry & 7-day abort-multipart rule on prefix 'tmp/'.
- Zero contact with any existing 15-state production 'outland-*-packs' bucket.
- Never prints or logs secret values.
"""
from __future__ import annotations

import argparse
import configparser
import json
import os
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path

STAGING_BUCKET = "outland-35state-staging"
FORBIDDEN_PREFIX = "outland-"
FORBIDDEN_SUFFIX = "-packs"
LOCATION = "wnam"
TMP_EXPIRE_DAYS = 14
TMP_ABORT_MULTIPART_DAYS = 7

ROOT = Path(__file__).resolve().parents[2]
RECEIPT_PATH = ROOT / "runs" / "r2_staging_bucket_receipt.json"


def find_wrangler() -> str:
    found = shutil.which("wrangler")
    if found:
        return found
    local_app = os.environ.get("LOCALAPPDATA", "")
    if local_app:
        candidates = sorted(
            Path(local_app).glob("npm-cache/_npx/*/node_modules/.bin/wrangler.cmd"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        if candidates:
            return str(candidates[0])
    raise FileNotFoundError("wrangler CLI not found on PATH or npx cache")


def run_wrangler(wrangler_bin: str, args: list[str], check: bool = False) -> subprocess.CompletedProcess:
    cmd = [wrangler_bin, *args]
    return subprocess.run(cmd, capture_output=True, text=True, check=check)


def load_r2_s3_client():
    import boto3

    acct = os.environ.get("R2_ACCOUNT_ID", "").strip()
    ak = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    sk = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
    endpoint = f"https://{acct}.r2.cloudflarestorage.com" if acct else ""

    if not (endpoint and ak and sk):
        rclone_paths = [
            Path(os.environ.get("APPDATA", "")) / "rclone" / "rclone.conf",
            Path.home() / ".config" / "rclone" / "rclone.conf",
        ]
        for rc in rclone_paths:
            if rc.exists():
                cfg = configparser.ConfigParser(interpolation=None)
                cfg.read(rc, encoding="utf-8")
                if "r2" in cfg:
                    sec = cfg["r2"]
                    endpoint = sec.get("endpoint", "").strip()
                    ak = sec.get("access_key_id", "").strip()
                    sk = sec.get("secret_access_key", "").strip()
                    break

    if not (endpoint and ak and sk):
        raise RuntimeError("R2 S3 credentials not found in env vars or rclone.conf [r2]")
    if not endpoint.startswith("https://"):
        endpoint = "https://" + endpoint

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name="auto",
    )


def provision(dry_run: bool = False) -> dict:
    assert STAGING_BUCKET == "outland-35state-staging"
    assert not STAGING_BUCKET.endswith(FORBIDDEN_SUFFIX)

    wrangler_bin = find_wrangler()
    result: dict = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "bucket": STAGING_BUCKET,
        "location": LOCATION,
        "dry_run": dry_run,
        "wrangler_bin": wrangler_bin,
        "steps": {},
    }

    # 1. Check if bucket already exists
    info_proc = run_wrangler(wrangler_bin, ["r2", "bucket", "info", STAGING_BUCKET])
    exists = info_proc.returncode == 0
    result["steps"]["pre_check_exists"] = exists

    if dry_run:
        result["steps"]["planned_commands"] = [
            f"wrangler r2 bucket create {STAGING_BUCKET} --location {LOCATION}",
            f"wrangler r2 bucket lifecycle add {STAGING_BUCKET} tmp-expire-14d tmp/ --expire-days {TMP_EXPIRE_DAYS} --abort-multipart-days {TMP_ABORT_MULTIPART_DAYS} -y",
            f"wrangler r2 bucket lifecycle list {STAGING_BUCKET}",
            f"boto3 head_bucket(Bucket='{STAGING_BUCKET}')",
        ]
        return result

    # 2. Create bucket if missing
    if not exists:
        create_proc = run_wrangler(
            wrangler_bin,
            ["r2", "bucket", "create", STAGING_BUCKET, "--location", LOCATION],
        )
        result["steps"]["create"] = {
            "returncode": create_proc.returncode,
            "stdout": create_proc.stdout.strip(),
            "stderr": create_proc.stderr.strip(),
        }
        if create_proc.returncode != 0 and "already exists" not in (create_proc.stdout + create_proc.stderr).lower():
            raise RuntimeError(f"Failed to create bucket: {create_proc.stderr or create_proc.stdout}")
    else:
        result["steps"]["create"] = {"skipped": "already_exists"}

    # 3. Inspect existing lifecycle rules and add tmp/ 14-day expiry + 7-day abort-multipart idempotently
    lc_list = run_wrangler(wrangler_bin, ["r2", "bucket", "lifecycle", "list", STAGING_BUCKET])
    has_tmp_rule = "tmp-expire-14d" in (lc_list.stdout or "")
    if not has_tmp_rule:
        lc_add = run_wrangler(
            wrangler_bin,
            [
                "r2", "bucket", "lifecycle", "add",
                STAGING_BUCKET, "tmp-expire-14d", "tmp/",
                "--expire-days", str(TMP_EXPIRE_DAYS),
                "--abort-multipart-days", str(TMP_ABORT_MULTIPART_DAYS),
                "-y",
            ],
        )
        result["steps"]["lifecycle_tmp"] = {
            "returncode": lc_add.returncode,
            "stdout": lc_add.stdout.strip(),
            "stderr": lc_add.stderr.strip(),
        }
    else:
        result["steps"]["lifecycle_tmp"] = {"skipped": "rule_already_present"}

    # 4. Verify via wrangler bucket info + lifecycle list + boto3 head_bucket
    post_info = run_wrangler(wrangler_bin, ["r2", "bucket", "info", STAGING_BUCKET])
    post_lc = run_wrangler(wrangler_bin, ["r2", "bucket", "lifecycle", "list", STAGING_BUCKET])
    result["steps"]["post_info"] = {
        "returncode": post_info.returncode,
        "stdout": post_info.stdout.strip(),
    }
    result["steps"]["post_lifecycle"] = {
        "returncode": post_lc.returncode,
        "stdout": post_lc.stdout.strip(),
    }

    s3 = load_r2_s3_client()
    head = s3.head_bucket(Bucket=STAGING_BUCKET)
    result["steps"]["s3_head_bucket"] = {
        "http_status": head.get("ResponseMetadata", {}).get("HTTPStatusCode"),
        "verified": head.get("ResponseMetadata", {}).get("HTTPStatusCode") == 200,
    }

    RECEIPT_PATH.parent.mkdir(parents=True, exist_ok=True)
    RECEIPT_PATH.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Provision isolated R2 staging bucket outland-35state-staging")
    parser.add_argument("--dry-run", action="store_true", help="Check status and print planned commands without mutating")
    args = parser.parse_args()

    res = provision(dry_run=args.dry_run)
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
