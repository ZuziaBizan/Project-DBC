import os
import requests
from datetime import date

RAW = '/Volumes/workspace/default/raw_data'
today = date.today().isoformat()

# 1. Download raw CERT file from the API (no transformations)
cert_dir = f'{RAW}/cert'
cert_file_path = f'{cert_dir}/domains_{today}.json'
os.makedirs(cert_dir, exist_ok=True)

response = requests.get('https://hole.cert.pl/domains/v2/domains.json',
                        timeout=120,
                        headers={'User-Agent': 'Mozilla/5.0'})
response.raise_for_status()

with open(cert_file_path, 'wb') as f:
    f.write(response.content)

print('Downloaded CERT file:', cert_file_path)

# 2. CERT (JSON spread over many lines, hence multiLine)
df_cert = spark.read.format('json')\
            .option('multiLine',True)\
            .load(cert_file_path)

df_cert.printSchema()

df_cert.write.format('delta')\
        .mode('overwrite')\
        .option('overwriteSchema',True)\
        .saveAsTable('workspace.prd_brz.cert')

# 3. Tranco (CSV without header)
df_tranco = spark.read.format('csv')\
            .schema('rank INT, domain STRING')\
            .option('header',False)\
            .load(f'{RAW}/tranco/*.csv')

df_tranco.write.format('delta')\
        .mode('overwrite')\
        .option('overwriteSchema',True)\
        .saveAsTable('workspace.prd_brz.tranco')

# 4. IANA TLDs (one line = one row)
df_tlds = spark.read.format('text')\
            .load(f'{RAW}/tlds-alpha-by-domain.txt')

df_tlds.write.format('delta')\
        .mode('overwrite')\
        .option('overwriteSchema',True)\
        .saveAsTable('workspace.prd_brz.tlds')

# 5. Brands (own CSV, uploaded to raw_data/brands/brands.csv; columns as in the source file)
df_brands = spark.read.format('csv')\
            .schema('id INT, brand STRING, official_domain STRING, category STRING')\
            .option('header',True)\
            .load(f'{RAW}/brands/brands.csv')

df_brands.write.format('delta')\
        .mode('overwrite')\
        .option('overwriteSchema',True)\
        .saveAsTable('workspace.prd_brz.brands')

# 6. Quick check
for t in ['cert','tranco','tlds','brands']:
    print(t, spark.table(f'workspace.prd_brz.{t}').count())