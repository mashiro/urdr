"""Compare the administrator's approval with the exact autodown policy."""

import json
import re
import time


NAME = "urdr-load-autodown"
TRUST = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {"Service": "ec2.amazonaws.com"},
            "Action": "sts:AssumeRole",
        }
    ],
}


def permissions(account):
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": [
                    "ec2:DescribeInstances",
                    "ec2:DescribeVpcs",
                    "ec2:DescribeSecurityGroups",
                ],
                "Resource": "*",
            },
            {
                "Effect": "Allow",
                "Action": "ec2:TerminateInstances",
                "Resource": f"arn:aws:ec2:*:{account}:instance/*",
                "Condition": {
                    "ArnEquals": {
                        "ec2:InstanceProfile": f"arn:aws:iam::{account}:instance-profile/{NAME}"
                    },
                    "StringEquals": {"ec2:InstanceMarketType": "spot"},
                    "StringLike": {
                        "ec2:ResourceTag/ray-cluster-name": [
                            f"urdr-??????????-{role}-????????"
                            for role in ("app", "db", "k6", "otelop")
                        ]
                    },
                },
            },
        ],
    }


def expected_profile(account):
    return {
        "arn": f"arn:aws:iam::{account}:instance-profile/{NAME}",
        "roles": [NAME],
        "trust": TRUST,
        "managed": [],
        "inline": {NAME: permissions(account)},
    }


def review(path, identities):
    if not path.is_file():
        raise RuntimeError(
            f"SkyPilot cannot verify IAM. Missing administrator approval at {path}"
        )
    record = json.loads(path.read_text())
    account = record["account"]
    if (
        not record["user"]
        or not record["workspace"]
        or not 0 <= time.time() - record["reviewed_at"] < 3600
        or record["identities"] != identities
        or not re.fullmatch(r"[0-9]{12}", account)
        or record["profile"] != expected_profile(account)
        or not re.fullmatch(r"ami-[0-9a-f]{17}", record["image"])
    ):
        raise RuntimeError("Expired or mismatched approval. Refusing to launch.")
    return record
