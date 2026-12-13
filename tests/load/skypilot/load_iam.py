"""Instance permissions for SkyPilot 0.14.3 autodown on AWS Spot."""

import json

import boto3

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


def verify(iam, account):
    profile = iam.get_instance_profile(InstanceProfileName=NAME)["InstanceProfile"]
    roles = profile["Roles"]
    managed = iam.list_attached_role_policies(RoleName=NAME)
    inline = iam.list_role_policies(RoleName=NAME)
    if (
        profile["Arn"] != f"arn:aws:iam::{account}:instance-profile/{NAME}"
        or len(roles) != 1
        or roles[0]["RoleName"] != NAME
        or roles[0]["AssumeRolePolicyDocument"] != TRUST
        or managed.get("IsTruncated")
        or managed["AttachedPolicies"]
        or inline.get("IsTruncated")
        or inline["PolicyNames"] != [NAME]
        or iam.get_role_policy(RoleName=NAME, PolicyName=NAME)["PolicyDocument"]
        != permissions(account)
    ):
        raise RuntimeError(
            f"Unexpected IAM configuration for {NAME}. Refusing to launch."
        )


def preflight():
    verify(boto3.client("iam"), boto3.client("sts").get_caller_identity()["Account"])


def create():
    """Create a fresh profile once. Never overwrite an existing role or profile."""
    iam = boto3.client("iam")
    account = boto3.client("sts").get_caller_identity()["Account"]
    try:
        iam.get_instance_profile(InstanceProfileName=NAME)
    except iam.exceptions.NoSuchEntityException:
        pass
    else:
        raise RuntimeError(f"Instance profile {NAME} already exists")
    iam.create_role(
        RoleName=NAME,
        AssumeRolePolicyDocument=json.dumps(TRUST),
        Description="SkyPilot autodown for urdr Spot load tests",
    )
    iam.put_role_policy(
        RoleName=NAME, PolicyName=NAME, PolicyDocument=json.dumps(permissions(account))
    )
    iam.create_instance_profile(InstanceProfileName=NAME)
    iam.add_role_to_instance_profile(InstanceProfileName=NAME, RoleName=NAME)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create", action="store_true")
    if parser.parse_args().create:
        create()
    else:
        preflight()
        print(f"Verified {NAME}")
