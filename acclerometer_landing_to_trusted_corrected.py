import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node Customer Trusted
CustomerTrusted_node1796596961889 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="CustomerTrusted_node1796596961889")

# Script generated for node Accelerometer Landing
AccelerometerLanding_node1796596959622 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_landing", transformation_ctx="AccelerometerLanding_node1796596959622")

# Script generated for node SQL Query
SqlQuery2086 = '''
select * from myDataSource
inner join al
on myDataSource.email = al.user
'''
SQLQuery_node1796646013474 = sparkSqlQuery(glueContext, query = SqlQuery2086, mapping = {"myDataSource":CustomerTrusted_node1796596961889, "al":AccelerometerLanding_node1796596959622}, transformation_ctx = "SQLQuery_node1796646013474")

# Script generated for node Drop Fields
SqlQuery2085 = '''
select user, timestamp, x, y, z from myDataSource
'''
DropFields_node1796597158803 = sparkSqlQuery(glueContext, query = SqlQuery2085, mapping = {"myDataSource":SQLQuery_node1796646013474}, transformation_ctx = "DropFields_node1796597158803")

# Script generated for node Accelerometer Trusted
EvaluateDataQuality().process_rows(frame=DropFields_node1796597158803, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1796596369027", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AccelerometerTrusted_node1796597061421 = glueContext.getSink(path="s3://stedi-proj-lp/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AccelerometerTrusted_node1796597061421")
AccelerometerTrusted_node1796597061421.setCatalogInfo(catalogDatabase="stedi",catalogTableName="accelerometer_trusted")
AccelerometerTrusted_node1796597061421.setFormat("json")
AccelerometerTrusted_node1796597061421.writeFrame(DropFields_node1796597158803)
job.commit()