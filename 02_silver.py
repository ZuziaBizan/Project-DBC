from pyspark.sql.types import *
from pyspark.sql.functions import *
from pyspark.sql.window import Window

cert = spark.table('workspace.prd_brz.cert')
tranco = spark.table('workspace.prd_brz.tranco')
tlds = spark.table('workspace.prd_brz.tlds')
brands = spark.table('workspace.prd_brz.brands')

# STEP 1: dimensions (master data)

# dim_tld (is_known_tld flag is added here, so after the join it tells if the TLD exists in the IANA list)
dim_tld = tlds.select(lower(trim(col('value'))).alias('tld'))\
            .filter(~col('tld').startswith('#') & (col('tld') != ''))\
            .dropDuplicates(['tld'])\
            .withColumn('is_known_tld',lit(True))

# dim_brand (brand_key = lowercase brand name used for matching, brand_name = nice label)
dim_brand = brands.select(col('id').alias('brand_id'),
                          lower(trim(col('brand'))).alias('brand_key'),
                          initcap(trim(col('brand'))).alias('brand_name'),
                          lower(trim(col('official_domain'))).alias('official_domain'),
                          lower(trim(col('category'))).alias('category'))\
            .dropDuplicates(['brand_key'])

# dim_tranco (1M rows)
dim_tranco = tranco.select(col('rank').alias('tranco_rank'),
                           lower(trim(col('domain'))).alias('base_domain'))\
            .dropDuplicates(['base_domain'])

# dim_date: sequence() makes an array of all dates, explode() turns it into rows
dim_date = spark.range(1)\
            .select(explode(sequence(to_date(lit('2026-01-01')),
                                     to_date(lit('2026-12-31')),
                                     expr('interval 1 day'))).alias('date'))\
            .withColumn('year',year('date'))\
            .withColumn('month',month('date'))\
            .withColumn('day_of_week',date_format('date','E'))\
            .withColumn('is_weekend',dayofweek('date').isin(1,7))

# STEP 2: fact table: 1 row = 1 domain entry on the CERT warning list
platforms = ['pages.dev','vercel.app','workers.dev','netlify.app',
             'lovable.app','googleapis.com','eu.cc','amazonaws.com']

fact = cert.select(col('RegisterPositionId').cast('long').alias('register_position_id'),
                   lower(trim(col('DomainAddress'))).alias('domain'),
                   to_date(col('InsertDate')).alias('insert_date'),
                   to_date(col('DeleteDate')).alias('delete_date'))\
            .filter(col('domain').isNotNull() & col('domain').contains('.'))\
            .dropDuplicates(['register_position_id'])

fact = fact.withColumn('domain_clean',regexp_replace(col('domain'),r'^www\.',''))\
            .withColumn('tld',regexp_extract(col('domain_clean'),r'([^.]+)$',1))\
            .withColumn('base_domain',regexp_extract(col('domain_clean'),r'([^.]+\.[^.]+)$',1))\
            .withColumn('is_hosting_platform',col('base_domain').isin(platforms))\
            .withColumn('is_deleted',col('delete_date').isNotNull())\
            .drop('domain_clean')

fact.printSchema()
fact.limit(10).display()

# STEP 3: brand matching (a join of the fact table with dim_brand)
# Short brand keys (max 3 chars, e.g. olx) must match a whole part of the domain,
# longer keys can be matched as a substring
brand_short = dim_brand.filter(length(col('brand_key')) <= 3)
brand_long = dim_brand.filter(length(col('brand_key')) > 3)

# Split domain (without www and TLD) into parts: allegro-pl.xyz -> [allegro, pl]
fact_tokens = fact.withColumn('domain_tokens',split(regexp_replace(col('domain'),r'^www\.|\.[^.]+$',''),r'[.\-_]'))
fact_exploded = fact_tokens.withColumn('token',explode(col('domain_tokens')))

match_short = fact_exploded.join(broadcast(brand_short),
                                 fact_exploded['token'] == brand_short['brand_key'],
                                 'inner')

match_long = fact.join(broadcast(brand_long),
                       fact['domain'].contains(brand_long['brand_key']),
                       'inner')

brand_cols = ['register_position_id','brand_key','brand_name','category']
brand_match = match_short.select(brand_cols).unionByName(match_long.select(brand_cols))

# A domain can match more than one brand key, so keep ONE brand per domain (the longest matching key).
# Thanks to this the fact table keeps 1 row = 1 domain.
w = Window.partitionBy('register_position_id').orderBy(length(col('brand_key')).desc(), col('brand_key'))

fact_brand = brand_match.withColumn('rn',row_number().over(w))\
            .filter(col('rn') == 1)\
            .drop('rn','brand_key')

# STEP 4: join the fact table with the dimensions (left joins keep every fact row)
fact_enriched = fact.join(dim_tld, 'tld', 'left')\
            .join(dim_tranco, 'base_domain', 'left')\
            .join(dim_date, col('insert_date') == dim_date['date'], 'left')\
            .join(fact_brand, 'register_position_id', 'left')\
            .drop('date')\
            .fillna(False, subset=['is_known_tld'])\
            .withColumn('is_in_tranco',col('tranco_rank').isNotNull() & ~col('is_hosting_platform'))

fact_enriched.printSchema()
fact_enriched.limit(10).display()

# STEP 5: save to prd_slv
tables = {'fact_cert_domain': fact,
          'fact_cert_domain_enriched': fact_enriched,
          'dim_tld': dim_tld,
          'dim_brand': dim_brand,
          'dim_tranco': dim_tranco,
          'dim_date': dim_date}

for name, df in tables.items():
    df.write.format('delta')\
        .mode('overwrite')\
        .option('overwriteSchema',True)\
        .saveAsTable(f'workspace.prd_slv.{name}')
    print(name, df.count())
