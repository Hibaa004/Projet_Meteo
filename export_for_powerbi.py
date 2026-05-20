import boto3
import json
import pandas as pd

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
    region_name="us-east-1"
)

resp = s3.list_objects_v2(Bucket="gold", Prefix="weather_analytics/")
files = [o["Key"]
         for o in resp.get("Contents", []) if o["Key"].endswith(".json")]

all_data = []
for key in files:
    records = json.loads(s3.get_object(Bucket="gold", Key=key)["Body"].read())
    all_data.extend(records)

df = pd.DataFrame(all_data)
df.to_csv("gold_weather.csv", index=False, encoding="utf-8-sig")
print(f"✅ Exporté : gold_weather.csv ({len(df)} lignes)")
