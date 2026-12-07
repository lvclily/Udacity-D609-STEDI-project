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

# Script generated for node Step Trainer Trusted
StepTrainerTrusted_node1796667649597 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="StepTrainerTrusted_node1796667649597")

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node1796667650268 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="AccelerometerTrusted_node1796667650268")

# Script generated for node Join
SqlQuery1590 = '''
select * from myDataSource
inner join al
on myDataSource.sensorreadingtime = al.timestamp
'''
Join_node1796667657746 = sparkSqlQuery(glueContext, query = SqlQuery1590, mapping = {"myDataSource":StepTrainerTrusted_node1796667649597, "al":AccelerometerTrusted_node1796667650268}, transformation_ctx = "Join_node1796667657746")

# Script generated for node Drop Dupes
SqlQuery1591 = '''
select distinct
sensorreadingtime, serialnumber, distancefromobject,
user, x, y, z
from myDataSource

'''
DropDupes_node1796669579328 = sparkSqlQuery(glueContext, query = SqlQuery1591, mapping = {"myDataSource":Join_node1796667657746}, transformation_ctx = "DropDupes_node1796669579328")

# Script generated for node Machine Learning Curated
EvaluateDataQuality().process_rows(frame=DropDupes_node1796669579328, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1796662562793", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
MachineLearningCurated_node1796667660197 = glueContext.getSink(path="s3://stedi-proj-lp/machine-learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="MachineLearningCurated_node1796667660197")
MachineLearningCurated_node1796667660197.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
MachineLearningCurated_node1796667660197.setFormat("json")
MachineLearningCurated_node1796667660197.writeFrame(DropDupes_node1796669579328)
job.commit()