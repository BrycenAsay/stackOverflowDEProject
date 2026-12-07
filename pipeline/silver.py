from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime
import logging

from utils import filter_statement, populate_pipeline_metadata

# ['AcceptedAnswerId', 'AnswerCount', 'ClosedDate', 'CommentCount', 'ContentLicense', 'CreationDate', 'Id', 'LastActivityDate', 'LastEditDate', 'LastEditorUserId', 'OwnerUserId', 'PostTypeId', 'Score', 'Tags', 'Title', 'ViewCount', 'source_site', 'source_file']

def create_silver_table(bronze_dir:str, bronze_file:str, silver_dir:str, silver_table_name:str, col_dtypes:dict, filter_cond:dict, filter_cond_not:dict={}, partition_column:str = "CreationDate"):
    """Creates a silver layer table from the bronze data given a generic definition of columns and data types
        
        Parameters:
            - bronze_dir : the directory that bronze data is stored in
            - bronze_file : the bronze data file, located within the bronze directory
            - silver_dir: the directory where the silver tables will be written to
            - silver_table_name: the name of the target silver table
            - col_dtypes: a dictionary where the column name is the key and the coresponding value is the datatype as a string value (optionally, you can add RENAME_TO between the name of the actual column being selected and an alias which you would like to assign, ex: 'select_col_name RENAME_TO rename_col_name')
            - filter_cond: a dictonary where the column name is the key and the coresponding value is a list of acceptable values
            - filter_cond_not (optional): takes a dictionary where the column name is the key and the coresponding value is a boolean, if true applies exclusion logic to the values list coresponding to the column instead of the default inclusive behavior
            - partition_column: the column name from which the partition will be derived (in this case it must be a date column of some sort)
            """
    # Created ingested at timestamp as soon as the function is called to ensure that the timestamp is as close to the start of the ingestion job as possible
    processed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    # reate a Spark Session called Silver Table Creation
    spark = (
        SparkSession.builder
            .master("local")
            .appName("Bronze Data to Silver Tables")
            .config('spark.sql.session.timeZone', 'UTC')
            .getOrCreate()
    )

    try:
        # Define the paths for the bronze data and silver table output and read the bronze data into a data frame
        bronze_path = bronze_dir + bronze_file
        silver_path = silver_dir + silver_table_name + '.parquet'
        bronze_df = spark.read.parquet(bronze_path)

        # Perform a count of the number of records in the bronze data after applying filter for comparison later
        silver_parent_count = bronze_df.filter(filter_statement(filter_cond, filter_cond_not)).count()

        # Select specified columns, apply the filter
        cast_formatting = lambda col_dtype_dict: [f'cast({x.split('RENAME_TO')[0].strip()} as {col_dtype_dict[x]}) as {x.split('RENAME_TO')[-1].strip()}' for x in col_dtype_dict]
        if silver_table_name == 'questions':
            special_cols = [f'regexp_extract_all(tags, "<([^>]+)>", 1) as tags', f'date_trunc("month", {partition_column}) as month_start', f'year(cast({partition_column} as timestamp)) as created_year', f'month(cast({partition_column} as timestamp)) as created_month']
        else:
            special_cols = []
        silver_data_no_metadata = (bronze_df
                       .selectExpr(*cast_formatting(col_dtypes), *special_cols)
                       .filter(filter_statement(filter_cond, filter_cond_not))
                       )

        # Add metadata column, populate said metadata column
        silver_data = populate_pipeline_metadata({'processed_at': processed_at}, silver_data_no_metadata.selectExpr('*', 'cast(Null as timestamp) as processed_at'))

        # Write data to the silver directory and create a partition if applicable
        if partition_column == 'CreationDate':
            silver_data.write.parquet(path=silver_path, partitionBy=['created_year', 'created_month'], mode='overwrite')
        elif partition_column != '':
            silver_data.write.parquet(path=silver_path, partitionBy=partition_column, mode='overwrite')
        else:
            silver_data.write.parquet(path=silver_path, mode='overwrite')

        # Optionally, read back the Parquet file to verify
        silverDF = spark.read.parquet(silver_path)
        silver_count = silverDF.count()

        if silver_parent_count == silver_count:
            print(f"Successfully created Silver table: {silver_table_name}.\nNumber of records in silver table: {silver_count}\nnumber of records in filtered bronze data: {silver_parent_count}\nconversion rate: {round((silver_count / silver_parent_count) * 100, 2)}%")
        if silver_parent_count != silver_count:
            print(f"Warning: Only {silver_count} out of {silver_parent_count} records were successfully converted. Conversion rate: {round((silver_count / silver_parent_count) * 100, 2)}%")

    except Exception as e:
        logging.error(f'Error during bronze data to silver table conversion: {e}')

def create_silver_derived_table(silver_dir:str, silver_parent_table:str, silver_child_table:str, cols:dict):
    """Creates a new silver layer table derived from a different silver layer table
        
        Parameters:
            - silver_dir: the directory where the silver tables are stored
            - silver_parent_table: the name of the table where the parent data is stored
            - silver_child_table: the name of the child table, the table where the data will get written to
            - cols: the columns that are to be selected from the parent silver table
            """
    # Created ingested at timestamp as soon as the function is called to ensure that the timestamp is as close to the start of the ingestion job as possible
    processed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    # reate a Spark Session called Silver Table Creation
    spark = (
        SparkSession.builder
            .master("local")
            .appName("Create Silver Derived Table")
            .config('spark.sql.session.timeZone', 'UTC')
            .getOrCreate()
    )

    try:
        # Define the paths for the bronze data and silver table output and read the bronze data into a data frame
        silver_parent_path = silver_dir + silver_parent_table + '.parquet'
        silver_child_path = silver_dir + silver_child_table + '.parquet'
        silver_parent_df = spark.read.parquet(silver_parent_path)
        
        # Perform a count of the number of records in the bronze data after applying filter for comparison later
        silver_parent_count = silver_parent_df.selectExpr('sum(size(tags))').first()[0]

        # Select specified columns, apply the filter
        if silver_child_table == 'question_tags':
            special_cols = [f'explode(tags) as tag']
        else:
            special_cols = []
        silver_data_no_metadata = (silver_parent_df
                       .selectExpr(*cols, *special_cols)
                       )

        # Add metadata column, populate said metadata column
        silver_data = populate_pipeline_metadata({'processed_at': processed_at}, silver_data_no_metadata.selectExpr('*', 'cast(Null as timestamp) as processed_at'))

        # Write data to the silver directory
        silver_data.write.parquet(path=silver_child_path, partitionBy=['created_year', 'created_month'], mode='overwrite')

        # Optionally, read back the Parquet file to verify
        silverDF = spark.read.parquet(silver_child_path)
        silver_count = silverDF.count()

        if silver_parent_count == silver_count:
            print(f"Successfully created Silver table: {silver_child_table}.\nExpected calculated number of records from silver parent table: {silver_count}\nnumber of records loaded into silver child table: {silver_parent_count}\nconversion rate: {round((silver_count / silver_parent_count) * 100, 2)}%")
        if silver_parent_count != silver_count:
            print(f"Warning: Only {silver_count} out of {silver_parent_count} records were successfully converted. Conversion rate: {round((silver_count / silver_parent_count) * 100, 2)}%")

    except Exception as e:
        logging.error(f'Error during bronze data to silver table conversion: {e}')

if __name__ == '__main__':
    create_silver_table(bronze_dir='bronze/',
                        bronze_file='Posts.parquet',
                        silver_dir='silver/',
                        silver_table_name='questions',
                        col_dtypes={'AcceptedAnswerId': 'int', 'AnswerCount': 'int', 'ClosedDate': 'timestamp', 'CommentCount': 'int', 
                                    'ContentLicense': 'string', 'CreationDate': 'timestamp', 'Id': 'int', 'LastActivityDate': 'timestamp', 
                                    'LastEditDate': 'timestamp', 'LastEditorUserId': 'int', 'OwnerUserId': 'int', 'PostTypeId': 'int', 
                                    'Score': 'int', 'Title': 'string', 'ViewCount': 'int', 
                                    'source_site': 'string', 'source_file': 'string', 'ingested_at RENAME_TO bronze_ingested_at': 'timestamp'},
                        filter_cond={'PostTypeId': [1]})
    create_silver_derived_table(silver_dir='silver/',
                                silver_parent_table='questions',
                                silver_child_table='question_tags',
                                cols=['Id', 'LastEditorUserId', 'OwnerUserId', 'PostTypeId', 'CreationDate', 'month_start', 'created_year', 'created_month', 'source_site', 'source_file', 'bronze_ingested_at']) 