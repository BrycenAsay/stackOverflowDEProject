from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime
import logging

from pipeline.utils import populate_pipeline_metadata

def convert_xml_to_parquet(source_site:str, xml_dir:str, xml_fname:str, parquet_dir:str, parquet_fname:str, column_names:list[str], xml_row_tag:str = 'row'):
    """Converts XML files to Parquet format to make data analytics loads and silver/gold transformations more efficient
    
    Parameters:
        - source_site : the name of the source site (e.g., 'StackOverflow')
        - xml_dir : the directory containing the xml file
        - xml_fname : the name of the xml file
        - parquet_dir : the directory to write the parquet file to
        - parquet_fname : the name of the output parquet file
        - column_names : a list of column names for the DataFrame to define an explicit, string only schema, at least one column name must be provided
        - xml_row_tag : the generic default is "row". Used to help Spark determine how to parse the xml file"""
    # Created ingested at timestamp as soon as the function is called to ensure that the timestamp is as close to the start of the ingestion job as possible
    ingested_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # Create a spark session called XML to Parquet Conversion
    spark = (
        SparkSession.builder
            .appName("XML to Parquet Conversion")
            .getOrCreate()
    )

    try:
        # Define the paths for the XML and Parquet files
        xml_path = xml_dir + xml_fname
        parquet_path = parquet_dir + parquet_fname

        # Perform a count of the number of records in the XML file for comparison later
        xml_count = (spark.read.text(xml_path) 
                       .select(F.size(F.split("value", "<row ")) - 1)
                       .groupBy().sum()
                       .first()[0])

        # Read the raw XML file into a DataFrame, specifying the rowTag and schema based on the provided column names
        metadata_columns = ["source_site", "source_file", "ingested_at"]
        schema_ddl = ",".join([f"{col_name} string" for col_name in column_names])
        xml_df = (spark.read.text(xml_path)
                  .filter(F.ltrim('value').startswith(f'<{xml_row_tag} '))
                  .select(F.from_xml('value', schema_ddl, {'inferSchema': False, 'attributePrefix': ''}).alias('xml'))
                  .selectExpr('xml.*', *[f'cast(Null as string) as {metadata_col}' for metadata_col in metadata_columns]))

        # Metadata dictionary to populate the DataFrame with source site, source file, and ingestion timestamp
        metadata_dict = dict().fromkeys(metadata_columns, None)
        metadata_dict['source_site'] = source_site
        metadata_dict['source_file'] = xml_fname
        metadata_dict['ingested_at'] = ingested_at
        xml_df = populate_pipeline_metadata(metadata_dict, xml_df)

        # Write the DataFrame to Parquet format
        xml_df.write.parquet(path=parquet_path, mode='overwrite')

        # Optionally, read back the Parquet file to verify
        parquetDF = spark.read.parquet(parquet_path)
        parquet_count = parquetDF.count()

        if xml_count == parquet_count:
            print(f"Successfully converted XML to Parquet.\nNumber of records in Parquet file: {parquet_count}\nnumber of records in XML file: {xml_count}\nconversion rate: {round((parquet_count / xml_count) * 100, 2)}%")
        if xml_count != parquet_count:
            print(f"Warning: Only {parquet_count} out of {xml_count} records were successfully converted. Conversion rate: {round((parquet_count / xml_count) * 100, 2)}%")

    except Exception as e:
        logging.error(f"Error during XML to Parquet conversion: {e}")

if __name__ == '__main__':
    convert_xml_to_parquet(source_site='stackOverflow.datascience', 
                           xml_dir='raw/', 
                           xml_fname='Posts.xml', 
                           parquet_dir='bronze/', 
                           parquet_fname='Posts.parquet', 
                           column_names=['AcceptedAnswerId', 'AnswerCount', 'Body', 'ClosedDate', 'CommentCount', 'CommunityOwnedDate', 'ContentLicense', 
                            'CreationDate', 'DeletionDate', 'FavoriteCount', 'Id', 'LastActivityDate', 'LastEditDate', 'LastEditorDisplayName', 
                            'LastEditorUserId', 'OwnerDisplayName', 'OwnerUserId', 'ParentId', 'PostTypeId', 'Score', 'Tags', 'Title', 'ViewCount'])