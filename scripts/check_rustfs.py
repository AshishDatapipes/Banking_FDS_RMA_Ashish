import os
import boto3
from botocore.config import Config
from dotenv import load_dotenv

load_dotenv(dotenv_path=".env")

access_key = os.getenv("RUSTFS_ACCESS_KEY")
secret_key = os.getenv("RUSTFS_SECRET_KEY")

if not access_key or not secret_key:
    raise RuntimeError("RustFS credentials are missing from .env")

client = boto3.client(
    "s3",
    endpoint_url="http://localhost:19000",
    aws_access_key_id=access_key,
    aws_secret_access_key=secret_key,
    region_name="us-east-1",
    config=Config(
        signature_version="s3v4",
        s3={"addressing_style": "path"}
    )
)

print("Checking RustFS connection...")

response = client.list_buckets()

print("\nConnection successful.")
print("Existing buckets:")

for bucket in response.get("Buckets", []):
    print(f"- {bucket['Name']}")

if not response.get("Buckets"):
    print("No buckets found.")
