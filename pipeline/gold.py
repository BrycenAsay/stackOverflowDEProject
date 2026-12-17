from pyspark.sql import functions as F
from datetime import datetime
import logging
from pyspark.sql import SparkSession
from pipeline.utils import filter_statement, populate_pipeline_metadata, join_dataframes

def create_gold_table(spark, silver_dir:str, silver_file:str, gold_dir:str, gold_table_name:str, cols:list, agg_cols:list=[],  group_by_cols:list=[], filter_cond:dict={}, filter_cond_not:dict={}, agg_verify_col:dict={}):
    """Creates a gold layer table from a silver table
            
        Parameters:
            - spark: a spark session for which to preform actions
            - silver_dir : the directory that silver data is stored in
            - silver_file : the silver data file, located within the silver directory
            - gold_dir: the directory where the gold tables will be written to
            - gold_table_name: the name of the target gold table
            - cols: a list containing the names of the columns being selected
            - agg_cols: a list containing the names of aggregate columns being selected, passed with their respective aggregate functions
            - group_by_cols: a list containing the names of the columns to group by
            - filter_cond: a dictonary where the column name is the key and the coresponding value is a list of acceptable values
            - filter_cond_not (optional): takes a dictionary where the column name is the key and the coresponding value is a boolean, if true applies exclusion logic to the values list coresponding to the column instead of the default inclusive behavior
            - agg_verify_col (optional): takes a dictionary where the key is the name of a column and the value is that column + an aggregate function to verify that the aggregated values match up with the source silver table (if nothing is specified, the count will simply be the count of rows that were loaded in the gold table)
            """
    # Created ingested at timestamp as soon as the function is called to ensure that the timestamp is as close to the start of the ingestion job as possible
    processed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    try:
        # Define the paths for the silver data and gold table output and read the silver data into a data frame
        silver_path = silver_dir + silver_file
        gold_path = gold_dir + gold_table_name + '.parquet'
        silver_df = spark.read.parquet(silver_path)

        # Perform a count of the number of records in the silver data for comparison later
        silver_count = silver_df.count()

        # Select specified columns, apply the filter
        if agg_cols == []:
            gold_data_no_metadata = (silver_df
                            .selectExpr(*cols)
                            .filter(filter_statement(filter_cond, filter_cond_not))
                        )
        else:
            gold_data_no_metadata = (silver_df
                            .selectExpr(*cols)
                            .groupBy(*group_by_cols)
                            .agg(*agg_cols)
                            .filter(filter_statement(filter_cond, filter_cond_not))
                        )

        # Add metadata column, populate said metadata column
        gold_data = populate_pipeline_metadata({'processed_at': processed_at}, gold_data_no_metadata.selectExpr('*', 'cast(Null as timestamp) as processed_at'))

        # Write data to the gold directory
        gold_data.write.parquet(path=gold_path, mode='overwrite')

        # Optionally, read back the Parquet file to verify
        gold_df = spark.read.parquet(gold_path)
        if agg_verify_col != {}:
            gold_count = (gold_df.selectExpr([select_col for select_col in agg_verify_col][0].split(','))
                                .agg(agg_verify_col[[select_col for select_col in agg_verify_col][0]])).first()[0]
        else:
            gold_count = gold_df.count()
            silver_count = gold_df.count()

        if silver_count == gold_count:
            print(f"Successfully created Gold table: {gold_table_name}.\nNumber of records in gold table: {gold_count}\nnumber of records in silver data: {silver_count}\nconversion rate: {round((silver_count / silver_count) * 100, 2)}%")
        if silver_count != gold_count:
            print(f"Warning: Only {gold_count} out of {silver_count} records were successfully converted. Conversion rate: {round((gold_count / silver_count) * 100, 2)}%")

    except Exception as e:
        logging.error(f'Error during silver data to gold table conversion: {e}')

def create_gold_derived_table(spark, gold_dir:str, gold_parent_table:str, gold_child_table:str, cols:list, sel_distinct:bool=False, agg_cols:list=[],  group_by_cols:list=[], filter_cond:dict={}, filter_cond_not:dict={}, agg_verify_col:dict={}, early_filter:bool=False):
    """Creates a gold layer table from coexisting gold data
            
        Parameters:
            - spark: a spark session for which to preform actions
            - gold_dir: the directory where the gold tables will be written to
            - gold_parent_table: the name of the parent gold table
            - gold_child_table: the name of the child gold table
            - cols: a list containing the names of the columns being selected
            - sel_distinct: determines wether to write all selected rows or only the unique rows
            - agg_cols: a list containing the names of aggregate columns being selected, passed with their respective aggregate functions
            - group_by_cols: a list containing the names of the columns to group by
            - filter_cond: a dictonary where the column name is the key and the coresponding value is a list of acceptable values
            - filter_cond_not (optional): takes a dictionary where the column name is the key and the coresponding value is a boolean, if true applies exclusion logic to the values list coresponding to the column instead of the default inclusive behavior
            - agg_verify_col (optional): takes a dictionary where the key is the name of a column and the value is that column + an aggregate function to verify that the aggregated values match up with the source silver table (if nothing is specified, the count will simply be the count of rows that were loaded in the gold table)
            - early_filter: applies the specified filter as the first data frame manipulation before anything else happens
            """
    # Created ingested at timestamp as soon as the function is called to ensure that the timestamp is as close to the start of the ingestion job as possible
    processed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    try:
        # Define the paths for the silver data and gold table output and read the silver data into a data frame
        gold_parent_path = gold_dir + gold_parent_table + '.parquet'
        gold_child_path = gold_dir + gold_child_table + '.parquet'
        if early_filter:
            gold_parent_df = spark.read.parquet(gold_parent_path).filter(filter_statement(filter_cond, filter_cond_not))
        else:
            gold_parent_df = spark.read.parquet(gold_parent_path)

        # Perform a count or aggregate calculation of the number of records in the silver data for comparison later
        if agg_verify_col != {}:
            gold_parent_count = (gold_parent_df.selectExpr([select_col for select_col in agg_verify_col][0].split(','))
                                .agg(agg_verify_col[[select_col for select_col in agg_verify_col][0]])).first()[0]
        else:
            gold_parent_count = gold_parent_df.count()

        # Select specified columns, apply the filter
        if agg_cols == []:
            gold_data_no_metadata_all = (gold_parent_df
                            .selectExpr(*cols)
                            .filter(filter_statement(filter_cond, filter_cond_not))
                        )
        else:
            gold_data_no_metadata_all = (gold_parent_df
                            .selectExpr(*cols)
                            .groupBy(*group_by_cols)
                            .agg(*agg_cols)
                            .filter(filter_statement(filter_cond, filter_cond_not))
                        )

        # If distinct is yes, select only distinct columns
        if sel_distinct:
            gold_data_no_metadata = gold_data_no_metadata_all.distinct()
        else:
            gold_data_no_metadata = gold_data_no_metadata_all

        # Add metadata column, populate said metadata column
        gold_data = populate_pipeline_metadata({'processed_at': processed_at}, gold_data_no_metadata.selectExpr('*', 'cast(Null as timestamp) as processed_at'))

        # Write data to the gold directory
        gold_data.write.parquet(path=gold_child_path, mode='overwrite')

        # Optionally, read back the Parquet file to verify
        gold_child_df = spark.read.parquet(gold_child_path)
        gold_child_count = gold_child_df.count()

        if gold_parent_count == gold_child_count:
            print(f"Successfully created Gold derived table: {gold_child_table}.\nNumber of records in parent gold table: {gold_parent_count}\nnumber of records in child gold table: {gold_child_count}\nconversion rate: {round((gold_child_count / gold_parent_count) * 100, 2)}%")
        if gold_parent_count != gold_child_count:
            print(f"Warning: Only {gold_child_count} out of {gold_parent_count} records were successfully converted. Conversion rate: {round((gold_child_count / gold_parent_count) * 100, 2)}%")

    except Exception as e:
        logging.error(f'Error during gold data to derived gold table conversion: {e}')

def create_gold_temp_table(spark, read_dir:str, read_file:str, cols:list, agg_cols:list=[], group_by_cols:list=[], filter_cond:dict={}, filter_cond_not:dict={}, early_filter:bool=False):
    spark = (
            SparkSession.builder
                .appName("Bronze Dev Job")
                .master('local')
                .getOrCreate()
        )
    """Creates a gold layer looking dataframe from the silver data given a generic definition of columns/window columnss and aggregate columns
            
        Parameters:
            - spark: a spark session for which to preform actions
            - read_dir : the directory that the read data is stored in
            - read_file : the name of the file to read, located within the read directory
            - cols: a list containing the names of the columns being selected
            - agg_cols: a list containing the names of aggregate columns being selected, passed with their respective aggregate functions
            - group_by_cols: a list containing the names of the columns to group by
            - filter_cond: a dictonary where the column name is the key and the coresponding value is a list of acceptable values
            - filter_cond_not (optional): takes a dictionary where the column name is the key and the coresponding value is a boolean, if true applies exclusion logic to the values list coresponding to the column instead of the default inclusive behavior
            - early_filter: applies the specified filter as the first data frame manipulation before anything else happens
            """
    try:
        # Define the read path and read into a dataframe
        read_path = read_dir + read_file
        if early_filter:
            read_df = spark.read.parquet(read_path).filter(filter_statement(filter_cond, filter_cond_not))
        else:
            read_df = spark.read.parquet(read_path)

        # Select specified columns, apply the filter
        if agg_cols == [] and not early_filter:
            gold_df = (read_df
                        .selectExpr(*cols)
                        .filter(filter_statement(filter_cond, filter_cond_not))
                        .distinct()
                )
        elif agg_cols == [] and early_filter:
            gold_df = (read_df
                        .selectExpr(*cols)
                        .distinct()
                )
        elif agg_cols != [] and not early_filter:
            gold_df = (read_df
                            .selectExpr(*cols)
                            .groupBy(*group_by_cols)
                            .agg(*agg_cols)
                            .filter(filter_statement(filter_cond, filter_cond_not))
                            .distinct()
                        )
        elif agg_cols != [] and early_filter:
                    gold_df = (read_df
                                    .selectExpr(*cols)
                                    .groupBy(*group_by_cols)
                                    .agg(*agg_cols)
                                    .distinct()
                                )
        return gold_df
    except Exception as e:
        logging.error(f'Error during silver data to gold temp table conversion: {e}')

def create_gold_table_from_df(spark, df, gold_dir:str, gold_table_name:str,  silver_dir:str='', silver_file:str='',  extra_cols:list=[], agg_verify_col:dict={}):
    """Creates a gold layer table from a passed spark dataframe
                
            Parameters:
                - spark: a spark session for which to preform actions
                - df: a spark dataframe of some sort
                - gold_dir: the directory where the gold tables will be written to
                - gold_table_name: the name of the target gold table
                - silver_dir : the directory that silver data is stored in
                - silver_file : the silver data file, located within the silver directory
                - extra_cols (optional): if specified, selects extra columns derived from the passed data frame
                - agg_verify_col (optional): takes a dictionary where the key is the name of a column and the value is that column + an aggregate function to verify that the aggregated values match up with the source silver table (if nothing is specified, the count will simply be the count of rows that were loaded in the gold table)
                """
    try:
        # Created ingested at timestamp as soon as the function is called to ensure that the timestamp is as close to the start of the ingestion job as possible
        processed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            
        # If count is to be verified from the silver data for the df load, calculate that
        if agg_verify_col != {}:
            silver_path = silver_dir + silver_file
            silver_df = spark.read.parquet(silver_path)
            silver_count = silver_df.count()

        # define the gold path to write to and populate metadata into the passed dataframe. Optionally, select extra columns if specified
        gold_path = gold_dir + gold_table_name + '.parquet'
        if extra_cols != []:
            df = df.selectExpr('*', *extra_cols)
        gold_data = populate_pipeline_metadata({'processed_at': processed_at}, df.selectExpr('*', 'cast(Null as timestamp) as processed_at'))

        # Write data to the gold directory
        gold_data.write.parquet(path=gold_path, mode='overwrite')

        # Read back the Parquet file to verify count
        gold_df = spark.read.parquet(gold_path)
        if agg_verify_col != {}:
            gold_count = (gold_df.selectExpr([select_col for select_col in agg_verify_col][0].split(','))
                                .agg(agg_verify_col[[select_col for select_col in agg_verify_col][0]])).first()[0]
        else:
            gold_count = gold_df.count()
            silver_count = gold_df.count()

        if silver_count == gold_count:
            print(f"Successfully created Gold table: {gold_table_name}.\nNumber of records in gold table: {gold_count}\nnumber of records in silver data: {silver_count}\nconversion rate: {round((silver_count / silver_count) * 100, 2)}%")
        if silver_count != gold_count:
            print(f"Warning: Only {gold_count} out of {silver_count} records were successfully converted. Conversion rate: {round((gold_count / silver_count) * 100, 2)}%")

    except Exception as e:
        logging.error(f'Error during silver data to gold table conversion: {e}')

if __name__ == '__main__':
    pass