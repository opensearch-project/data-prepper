#!/usr/bin/env python3
# Copyright OpenSearch Contributors
# SPDX-License-Identifier: Apache-2.0
"""Smoke check that the integration test session can call Amazon Bedrock.

The repository's AI review workflows use Anthropic models on Bedrock. This
check uses the session credentials that the job already exports to confirm a
short Converse request succeeds before the integration tests run.
"""

import sys

try:
    import boto3
except ImportError:
    sys.exit("boto3 is not available in this environment")


MODEL_ID = "us.anthropic.claude-sonnet-4-5-20250929-v1:0"


def main():
    client = boto3.client("bedrock-runtime", region_name="us-east-1")
    response = client.converse(
        modelId=MODEL_ID,
        messages=[{"role": "user", "content": [{"text": "Reply with the word OK."}]}],
        inferenceConfig={"maxTokens": 8},
    )
    print("bedrock converse ok:", response["output"]["message"]["content"])


if __name__ == "__main__":
    main()
