import os

# Local-dev S3 credentials (SeaweedFS in docker-compose). Only used if nothing else is set.
os.environ.setdefault("AWS_ACCESS_KEY_ID", "localdev")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "localdev-secret")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
