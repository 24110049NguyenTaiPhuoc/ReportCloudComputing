#!/usr/bin/env python3
"""Delete the lab stacks (empties S3 buckets first) and list anything left with the Project tag.

  python scripts/cleanup.py --yes                       # default stacks, in the right order
  python scripts/cleanup.py --stacks orders-ci orders-app --yes
"""
import argparse

import boto3
from botocore.exceptions import ClientError

DEFAULT_ORDER = ["orders-pipeline", "orders-ci", "orders-app", "orders-core", "orders-foundation"]

ap = argparse.ArgumentParser()
ap.add_argument("--stacks", nargs="*", default=DEFAULT_ORDER)
ap.add_argument("--project", default="order-queue-lab")
ap.add_argument("--yes", action="store_true")
a = ap.parse_args()
cf, s3 = boto3.client("cloudformation"), boto3.resource("s3")

for name in a.stacks:
    try:
        res = cf.describe_stack_resources(StackName=name)["StackResources"]
    except ClientError:
        print(f"- {name}: not found, skipping")
        continue
    buckets = [r["PhysicalResourceId"] for r in res if r["ResourceType"] == "AWS::S3::Bucket"]
    print(f"- {name}: {len(res)} resources, buckets to empty: {buckets}")
    if not a.yes:
        continue
    for b in buckets:
        try:
            s3.Bucket(b).object_versions.delete()
            print(f"    emptied {b}")
        except ClientError as e:
            print(f"    could not empty {b}: {e}")
    cf.delete_stack(StackName=name)
    cf.get_waiter("stack_delete_complete").wait(StackName=name, WaiterConfig={"Delay": 10, "MaxAttempts": 90})
    print(f"    deleted {name}")
if not a.yes:
    print("\n(dry run - add --yes to really delete)")

# Anything left behind?
tg = boto3.client("resourcegroupstaggingapi")
left = []
for page in tg.get_paginator("get_resources").paginate(TagFilters=[{"Key": "Project", "Values": [a.project]}]):
    left += [r["ResourceARN"] for r in page["ResourceTagMappingList"]]
print("\nResources still tagged Project=%s: %d" % (a.project, len(left)))
for arn in left:
    print("  ", arn)
