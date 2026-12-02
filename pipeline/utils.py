from pyspark.sql import SparkSession

def populate_pipeline_metadata(metadata_dict: dict, dataframe):
    """Populates the pipeline metadata table with information about the source site and the number of records in the DataFrame
    
    Parameters:
        - metadata_dict : a dictionary containing the metadata information to be added to the DataFrame
        - dataframe : the DataFrame containing the data to be processed"""

    return_df = dataframe.na.fill(metadata_dict)
    return return_df