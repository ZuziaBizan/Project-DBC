from pyspark.sql.types import *
from pyspark.sql.functions import *

enriched = spark.table('workspace.prd_slv.fact_cert_domain_enriched')

total_domains = enriched.count()

# Brand summary: how many domains from the CERT list contain a brand name
brand_summary = enriched.filter(col('brand_name').isNotNull())\
            .groupBy('brand_name','category')\
            .agg(count('*').alias('domains_count'),
                 sum(when(col('is_in_tranco'),1).otherwise(0)).alias('domains_in_tranco'),
                 min('insert_date').alias('first_seen'),
                 max('insert_date').alias('last_seen'))\
            .withColumn('share_of_list_pct',round(col('domains_count')/total_domains*100,2))\
            .withColumnRenamed('brand_name','brand')\
            .withColumnRenamed('category','brand_category')\
            .sort(col('domains_count').desc())

brand_summary.write.format('delta')\
        .mode('overwrite')\
        .option('overwriteSchema',True)\
        .saveAsTable('workspace.prd_gld.brand_summary')

brand_summary.display()