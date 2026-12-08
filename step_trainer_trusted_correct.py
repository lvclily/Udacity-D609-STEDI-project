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

# Script generated for node Customer Curated
CustomerCurated_node1796661560174 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_curated", transformation_ctx="CustomerCurated_node1796661560174")

# Script generated for node Step Trainer Landing
StepTrainerLanding_node1796661561291 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_landing", transformation_ctx="StepTrainerLanding_node1796661561291")

# Script generated for node Join
SqlQuery1742 = '''
select myDataSource.sensorreadingtime, myDataSource.serialnumber, myDataSource.distancefromobject from myDataSource
inner join cc
on myDataSource.serialnumber = cc.serialnumber
'''
Join_node1796661563424 = sparkSqlQuery(glueContext, query = SqlQuery1742, mapping = {"myDataSource":StepTrainerLanding_node1796661561291, "cc":CustomerCurated_node1796661560174}, transformation_ctx = "Join_node1796661563424")

# Script generated for node Step Trainer Trusted
EvaluateDataQuality().process_rows(frame=Join_node1796661563424, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1796661520685", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
StepTrainerTrusted_node1796661565742 = glueContext.getSink(path="s3://stedi-proj-lp/step_trainer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="StepTrainerTrusted_node1796661565742")
StepTrainerTrusted_node1796661565742.setCatalogInfo(catalogDatabase="stedi",catalogTableName="step_trainer_trusted")
StepTrainerTrusted_node1796661565742.setFormat("json")
StepTrainerTrusted_node1796661565742.writeFrame(Join_node1796661563424)
job.commit()