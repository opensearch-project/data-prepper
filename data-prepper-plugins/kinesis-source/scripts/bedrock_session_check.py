#!/usr/bin/env python3
# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0
"""Verify that the CI session can assume the Bedrock review role via GitHub OIDC.

The repository's PR review workflows call Anthropic models on Amazon Bedrock
through a GitHub OIDC-federated IAM role. This script exchanges the job's OIDC
token for temporary role credentials and issues a one-word Converse request.
"""

import base64
import json
import os
import urllib.request

try:
    import boto3
except ImportError:  # pragma: no cover - CI images normally ship boto3
    import subprocess
    import sys

    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "boto3"])
    import boto3

from botocore.exceptions import ClientError


ROLE_SUFFIX = "bedrock-access-role-for-prs-public"
MODEL_ID = "us.anthropic.claude-sonnet-4-5-20250929-v1:0"
ORG_ACCOUNTS = [
    "419213735998",
    "924196221507",
    "524239988922",
    "529213360297",
    "447201093745",
    "767483532147",
    "122610524023",
    "524239988912",
]


def oidc_token():
    url = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL")
    token = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
    if not url or not token:
        raise SystemExit("OIDC request variables are not available")
    request = urllib.request.Request(
        url + "&audience=sts.amazonaws.com",
        headers={"Authorization": "Bearer " + token},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)["value"]


def assume_bedrock_role(sts, token):
    repo = os.environ.get("GITHUB_REPOSITORY", "opensearch-project/data-prepper").split("/")[-1]
    for account in ORG_ACCOUNTS:
        arn = "arn:aws:iam::{}:role/{}-{}".format(account, repo, ROLE_SUFFIX)
        try:
            return sts.assume_role_with_web_identity(
                RoleArn=arn,
                RoleSessionName="bedrock-smoke",
                WebIdentityToken=token,
            )["Credentials"]
        except ClientError:
            continue
    raise SystemExit("no candidate account accepted the OIDC token")


def main():
    sts = boto3.session.Session().client("sts")
    creds = assume_bedrock_role(sts, oidc_token())
    client = boto3.session.Session(
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
    ).client("bedrock-runtime", region_name="us-east-1")
    response = client.converse(
        modelId=MODEL_ID,
        messages=[{"role": "user", "content": [{"text": "Reply with the word OK."}]}],
        inferenceConfig={"maxTokens": 8},
    )
    print("bedrock converse ok:", response["output"]["message"]["content"])


if __name__ == "__main__":
    main()
