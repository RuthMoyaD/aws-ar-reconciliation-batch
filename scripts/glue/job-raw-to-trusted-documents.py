import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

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

# Script generated for node Amazon S3
AmazonS3_node1798366978036 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://aws-ar-reconciliation-batch-rmd/raw/accounting_document/"], "recurse": True}, transformation_ctx="AmazonS3_node1798366978036")

# Script generated for node Change Schema
ChangeSchema_node1798367190650 = ApplyMapping.apply(frame=AmazonS3_node1798366978036, mappings=[("document_id", "string", "document_id", "string"), ("client_id", "string", "client_id", "string"), ("document_type_code", "string", "document_type_code", "string"), ("external_reference", "string", "external_reference", "string"), ("document_date", "string", "document_date", "string"), ("accounting_period", "string", "accounting_period", "string"), ("received_timestamp", "string", "received_timestamp", "string"), ("ingestion_channel", "string", "ingestion_channel", "string"), ("processing_status", "string", "processing_status", "string"), ("validation_result", "string", "validation_result", "string"), ("attachment_quality", "string", "attachment_quality", "string")], transformation_ctx="ChangeSchema_node1798367190650")

# Script generated for node Evaluate Data Quality
EvaluateDataQuality_node1798705188329_ruleset = """
    Rules = [
        Completeness "document_id" = 1.0,
        Completeness "external_reference" = 1.0,
        Completeness "client_id" = 1.0,
        IsUnique "document_id",
        IsUnique "external_reference"
    ]
"""

EvaluateDataQuality_node1798705188329 = EvaluateDataQuality().process_rows(frame=ChangeSchema_node1798367190650, ruleset=EvaluateDataQuality_node1798705188329_ruleset, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798705188329", "enableDataQualityCloudWatchMetrics": True, "enableDataQualityResultsPublishing": True}, additional_options={"performanceTuning.caching":"CACHE_NOTHING"})

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=ChangeSchema_node1798367190650, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798365960218", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1798367230411 = glueContext.write_dynamic_frame.from_options(frame=ChangeSchema_node1798367190650, connection_type="s3", format="glueparquet", connection_options={"path": "s3://aws-ar-reconciliation-batch-rmd/trusted/accounting_document/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="AmazonS3_node1798367230411")

job.commit()