import os
from datetime import date
import requests

# 1. Fetch fresh data from CERT Polska API (save raw file)
today = date.today().isoformat()
cert_dir = "/Volumes/workspace/default/raw_data/cert"
cert_file_path = f"{cert_dir}/domains_{today}.json"

os.makedirs(cert_dir, exist_ok=True)

response = requests.get(
    "https://hole.cert.pl/domains/v2/domains.json",
    timeout=120,
    headers={"User-Agent": "Mozilla/5.0"}
)
response.raise_for_status()

with open(cert_file_path, "wb") as f:
    f.write(response.content)

print("Downloaded CERT file:", cert_file_path)


# 2. Import data from Tranco CSV
df_tranco = spark.read.csv(
    "/Volumes/workspace/default/raw_data/tranco/*.csv",
    header=False,
    schema="rank INT, domain STRING"
)

df_tranco.write.mode("overwrite").saveAsTable("workspace.default.tranco_bronze")


# 3. Import data from downloaded CERT domains.json
df_cert = spark.read.option("multiLine", True).json(cert_file_path)

df_cert.write.mode("overwrite").saveAsTable("workspace.default.cert_active_bronze")


# 4. Import data from IANA TLDs TXT
df_tlds = spark.read.text(
    "/Volumes/workspace/default/raw_data/tlds-alpha-by-domain.txt"
)

df_tlds.write.mode("overwrite").saveAsTable("workspace.default.tlds_bronze")