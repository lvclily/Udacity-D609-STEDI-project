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

# Script generated for node Customer Landing
CustomerLanding_node1796531369009 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://stedi-proj-lp/customer/landing/"], "recurse": True}, transformation_ctx="CustomerLanding_node1796531369009")

# Script generated for node Share with research
SqlQuery2016 = '''
SELECT * FROM myDataSource
WHERE shareWithResearchAsOfDate IS NOT NULL AND shareWithResearchAsOfDate != 0
'''
Sharewithresearch_node1796531549958 = sparkSqlQuery(glueContext, query = SqlQuery2016, mapping = {"myDataSource":CustomerLanding_node1796531369009}, transformation_ctx = "Sharewithresearch_node1796531549958")

# Script generated for node Customer Trusted
EvaluateDataQuality().process_rows(frame=Sharewithresearch_node1796531549958, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1796531240819", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
CustomerTrusted_node1796532202892 = glueContext.getSink(path="s3://stedi-proj-lp/customer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="CustomerTrusted_node1796532202892")
CustomerTrusted_node1796532202892.setCatalogInfo(catalogDatabase="stedi",catalogTableName="customer_trusted")
CustomerTrusted_node1796532202892.setFormat("json")
CustomerTrusted_node1796532202892.writeFrame(Sharewithresearch_node1796531549958)
job.commit()