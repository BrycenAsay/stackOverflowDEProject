from pyspark.sql import SparkSession

def populate_pipeline_metadata(metadata_dict: dict, dataframe):
    """Populates the pipeline metadata table with information about the source site and the number of records in the DataFrame
    
    Parameters:
        - metadata_dict : a dictionary containing the metadata information to be added to the DataFrame
        - dataframe : the DataFrame containing the data to be processed"""

    return_df = dataframe.na.fill(metadata_dict)
    return return_df

def filter_statement(key_val_dict:dict, not_dict:dict):
    """Creates a generic filter statement of IN or NOT IN based on a column/values dictionary and a columns/is_exclusive dictionary
    
    Parameters:
        - key_val_dict: a dictionary where the key is a column name and the coresponding value is a list of values
        - not_dict: a dictionary where the key is a column name and the coresponding value is a boolean representing is_exclusive
    """
    if key_val_dict == {}:
        return '1 = 1'
    yes_not_logic = lambda key, not_logic: ' NOT' if key in not_logic and not_logic[key] is True else ''
    needs_str_formatting = lambda val: '"' + val + '"' if type(val) == str else str(val)
    return ' AND '.join([f'{x}{yes_not_logic(x, not_dict)} IN ({', '.join([needs_str_formatting(val) for val in key_val_dict[x]])})' for x in key_val_dict])

def join_dataframes(dfs:list, tmp_tbl_names:list, sql_statement:str):
    # Create a spark session called join dataframes
    spark = (
        SparkSession.builder
            .appName("Join Spark Dataframes")
            .getOrCreate()
    )

    for df, tbl_name in zip(dfs, tmp_tbl_names):
        df.createOrReplaceTempView(tbl_name)
    return spark.sql(sql_statement)

def read_parquet(read_dir, read_fname):
    """Simply creates a spark session and reads a parquet file, returning the dataframe. No extra fancy steps
    
    Parameters:
        - read_dir: the directory where the file is located
        - read_fname: the name of the file you want to read"""
    spark = (
            SparkSession.builder
                .appName("Create a Dataframe from a Parquet File")
                .getOrCreate()
        )
    return spark.read.parquet(f'{read_dir}{read_fname}')