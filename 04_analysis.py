from pyspark.sql.types import *
from pyspark.sql.functions import *

enriched = spark.table('workspace.prd_slv.fact_cert_domain_enriched')
dim_tranco = spark.table('workspace.prd_slv.dim_tranco')

# TLD over-representation vs Tranco
total_cert = enriched.count()
total_tranco = dim_tranco.count()

cert_tld = enriched.groupBy('tld').agg(count('*').alias('cert_domains'))\
            .withColumn('cert_share',col('cert_domains')/total_cert)

tranco_tld = dim_tranco.withColumn('tld',regexp_extract(col('base_domain'),r'([^.]+)$',1))\
            .groupBy('tld').agg(count('*').alias('tranco_domains'))\
            .withColumn('tranco_share',col('tranco_domains')/total_tranco)

tld_overrep = cert_tld.join(tranco_tld, 'tld', 'left')\
            .filter(col('cert_domains') >= 20)\
            .withColumn('overrepresentation',col('cert_share')/col('tranco_share'))\
            .sort(col('overrepresentation').desc())

tld_overrep.display()

# New domains per day (day_of_week and is_weekend come from dim_date, joined in silver)
daily_new = enriched.groupBy('insert_date','day_of_week','is_weekend')\
            .agg(count('*').alias('new_domains'))\
            .sort(col('insert_date').asc())

daily_new.display()