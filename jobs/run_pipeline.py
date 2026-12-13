from pipeline.bronze import convert_xml_to_parquet
from pipeline.silver import create_silver_table, create_silver_derived_table, create_silver_temp_table, create_silver_table_from_df
from pipeline.utils import join_dataframes
from pyspark.sql import SparkSession

#----------------------------- DEV JOBS ------------------------------------#

def bronze_dev_job():
    bronze_spark_session = (
        SparkSession.builder
            .appName("Bronze Dev Job")
            .getOrCreate()
    )
    convert_xml_to_parquet(spark=bronze_spark_session,
                           source_site='stackOverflow.datascience', 
                           xml_dir='raw/', 
                           xml_fname='Posts.xml', 
                           parquet_dir='bronze/', 
                           parquet_fname='Posts.parquet', 
                           column_names=['AcceptedAnswerId', 'AnswerCount', 'Body', 'ClosedDate', 'CommentCount', 'CommunityOwnedDate', 'ContentLicense', 
                            'CreationDate', 'DeletionDate', 'FavoriteCount', 'Id', 'LastActivityDate', 'LastEditDate', 'LastEditorDisplayName', 
                            'LastEditorUserId', 'OwnerDisplayName', 'OwnerUserId', 'ParentId', 'PostTypeId', 'Score', 'Tags', 'Title', 'ViewCount'])
    
def silver_dev_job():
    silver_spark_session = (
            SparkSession.builder
                .appName("Silver Dev Job")
                .getOrCreate()
        )
    # create silver questions table
    create_silver_table(spark=silver_spark_session,
                        bronze_dir='bronze/',
                        bronze_file='Posts.parquet',
                        silver_dir='silver/',
                        silver_table_name='questions',
                        col_dtypes={'AcceptedAnswerId': 'int', 'AnswerCount': 'int', 'ClosedDate': 'timestamp', 'CommentCount': 'int', 
                                    'ContentLicense': 'string', 'CreationDate': 'timestamp', 'Id': 'int', 'LastActivityDate': 'timestamp', 
                                    'LastEditDate': 'timestamp', 'LastEditorUserId': 'int', 'OwnerUserId': 'int', 'PostTypeId': 'int', 
                                    'Score': 'int', 'Title': 'string', 'ViewCount': 'int', 
                                    'source_site': 'string', 'source_file': 'string', 'ingested_at RENAME_TO bronze_ingested_at': 'timestamp'},
                        filter_cond={'PostTypeId': [1]})
    # create silver question_tags table from questions table
    create_silver_derived_table(spark=silver_spark_session,
                                silver_dir='silver/',
                                silver_parent_table='questions',
                                silver_child_table='question_tags',
                                cols=['Id', 'LastEditorUserId', 'OwnerUserId', 'PostTypeId', f'explode(tags) as tag', 'CreationDate', 'month_start', 'created_year', 'created_month', 'source_site', 'source_file', 'bronze_ingested_at'])
    # define excerpts, wiki, and tags in seperate dataframes and join them together to form the tags_data silver table, then create the silver table from the dataframe
    excerpts_df = create_silver_temp_table(spark=silver_spark_session,
                                            bronze_dir='bronze/',
                                                bronze_file='Posts.parquet',
                                                col_dtypes={'Body RENAME_TO ExcerptBody': 'string', 'CreationDate RENAME_TO ExcerptCreationDate': 'timestamp', 
                                                            'Id RENAME_TO ExcerptId': 'int', 'LastActivityDate RENAME_TO ExcerptLastActivityDate': 'timestamp', 
                                                            'LastEditDate RENAME_TO ExcerptLastEditDate': 'timestamp'},
                                                filter_cond={'PostTypeId': [4]})
    wiki_df = create_silver_temp_table(spark=silver_spark_session,
                                            bronze_dir='bronze/',
                                            bronze_file='Posts.parquet',
                                            col_dtypes={'Body RENAME_TO WikiBody': 'string', 'CreationDate RENAME_TO WikiCreationDate': 'timestamp', 
                                                        'Id RENAME_TO WikiId': 'int', 'LastActivityDate RENAME_TO WikiLastActivityDate': 'timestamp', 
                                                        'LastEditDate RENAME_TO WikiLastEditDate': 'timestamp'},
                                            filter_cond={'PostTypeId': [5]})
    tags_df = create_silver_temp_table(spark=silver_spark_session,
                                            bronze_dir='bronze/',
                                            bronze_file='Tags.parquet',
                                            col_dtypes={'Id': 'int', 'TagName': 'string', 'Count': 'int', 'ExcerptPostId': 'int', 'WikiPostId': 'int', 
                                                        'source_site': 'string', 'source_file': 'string', 'ingested_at RENAME_TO bronze_ingested_at': 'timestamp'},
                                            filter_cond='')
    tags_data_df = join_dataframes(spark=silver_spark_session,
                                    dfs = [tags_df, excerpts_df, wiki_df],
                                    tmp_tbl_names = ['tags', 'excerpts', 'wiki'],
                                    sql_statement="""SELECT a.Id, a.TagName, a.Count, 
                                                            a.ExcerptPostId, b.ExcerptBody, b.ExcerptCreationDate, b.ExcerptLastActivityDate, b.ExcerptLastEditDate, 
                                                            a.WikiPostId, c.WikiBody, c.WikiCreationDate, c.WikiLastActivityDate, c.WikiLastEditDate,
                                                            a.source_site, a.source_file, a.bronze_ingested_at
                                                     FROM tags a
                                      
                                                        LEFT JOIN excerpts b
                                                        ON a.ExcerptPostId = b.ExcerptId
    
                                                        LEFT JOIN wiki c
                                                        ON a.WikiPostId = c.WikiId""")
    create_silver_table_from_df(spark=silver_spark_session,
                                    load_df=tags_data_df,
                                    silver_dir='silver/',
                                    silver_table_name='tags_data',
                                    partition_column='')
    # create silver calendar table for joining so we still report months where the count of a given tag is zero
    create_silver_derived_table(spark=silver_spark_session,
                                silver_dir='silver/',
                                silver_parent_table='questions',
                                silver_child_table='calendar',
                                subquery_cols=["explode(sequence(min(month_start), max(month_start), INTERVAL '1 MONTH')) as calendar_date"],
                                cols=["calendar_date", "year(calendar_date) as calendar_year", "month(calendar_date) as calendar_month"],
                                partition_column='')
    # create silver answers table
    answers_df_untagged = create_silver_temp_table(spark=silver_spark_session,
                                                        bronze_dir='bronze/',
                                                        bronze_file='Posts.parquet',
                                                        col_dtypes={'Id': 'int', 'ParentId': 'int', 'Score': 'int', 'CreationDate': 'timestamp', 
                                                                    'ContentLicense': 'string', 'source_site': 'string', 
                                                                    'source_file': 'string', 'ingested_at RENAME_TO bronze_ingested_at': 'timestamp'},
                                                        filter_cond={'PostTypeId': [2]})
    questions_df = silver_spark_session.read.parquet('silver/questions.parquet')
    answers_df_tagged = join_dataframes(spark=silver_spark_session,
                                        dfs=[answers_df_untagged, questions_df], 
                                        tmp_tbl_names=['answers', 'questions'], 
                                        sql_statement=f"""SELECT a.*, date_trunc('month', a.CreationDate) as month_start, year(a.CreationDate) as created_year, month(a.CreationDate) as created_month,
                                                                                                                    (CASE WHEN b.AcceptedAnswerId is not null then 'Y' else 'N' end) as is_accepted
                                                                                                            FROM answers a
    
                                                                                                            LEFT OUTER JOIN questions b
                                                                                                            ON a.Id = b.AcceptedAnswerId""")
    create_silver_table_from_df(spark=silver_spark_session,
                                        load_df=answers_df_tagged,
                                        silver_dir='silver/',
                                        silver_table_name='answers')

#----------------------------- PROD JOBS ------------------------------------#

def bronze_prod_job():
    bronze_spark_session = (
        SparkSession.builder
            .appName("Bronze Prod Job")
            .getOrCreate()
    )
    convert_xml_to_parquet(spark=bronze_spark_session,
                           source_site='stackOverflow.stackOverflow', 
                           xml_dir='dbfs:/FileStore/users/basay2/stackoverflow/raw/', 
                           xml_fname='Tags.xml', 
                           parquet_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/', 
                           parquet_fname='Tags.parquet', 
                           column_names=['Id', 'TagName', 'Count', 'ExcerptPostId', 'WikiPostId', 'IsModeratorOnly', 'IsRequired'])
    convert_xml_to_parquet(spark=bronze_spark_session,
                           source_site='stackOverflow.datascience', 
                           xml_dir='dbfs:/FileStore/users/basay2/stackoverflow/raw/', 
                           xml_fname='Posts.xml.bz2', 
                           parquet_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/', 
                           parquet_fname='Posts.parquet', 
                           column_names=['AcceptedAnswerId', 'AnswerCount', 'Body', 'ClosedDate', 'CommentCount', 'CommunityOwnedDate', 'ContentLicense', 
                            'CreationDate', 'DeletionDate', 'FavoriteCount', 'Id', 'LastActivityDate', 'LastEditDate', 'LastEditorDisplayName', 
                            'LastEditorUserId', 'OwnerDisplayName', 'OwnerUserId', 'ParentId', 'PostTypeId', 'Score', 'Tags', 'Title', 'ViewCount'])
    
def silver_prod_job(starts_on_step=1):
    silver_spark_session = (
            SparkSession.builder
                .appName("Silver Prod Job")
                .getOrCreate()
        )
    if starts_on_step <= 1:
        # create silver questions table
        create_silver_table(spark=silver_spark_session,
                            bronze_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/',
                            bronze_file='Posts.parquet',
                            silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                            silver_table_name='questions',
                            col_dtypes={'AcceptedAnswerId': 'int', 'AnswerCount': 'int', 'ClosedDate': 'timestamp', 'CommentCount': 'int', 
                                        'ContentLicense': 'string', 'CreationDate': 'timestamp', 'Id': 'int', 'LastActivityDate': 'timestamp', 
                                        'LastEditDate': 'timestamp', 'LastEditorUserId': 'int', 'OwnerUserId': 'int', 'PostTypeId': 'int', 
                                        'Score': 'int', 'Title': 'string', 'ViewCount': 'int', 
                                        'source_site': 'string', 'source_file': 'string', 'ingested_at RENAME_TO bronze_ingested_at': 'timestamp'},
                            filter_cond={'PostTypeId': [1]})
    if starts_on_step <= 2:
        # create silver question_tags table from questions table
        create_silver_derived_table(spark=silver_spark_session,
                                    silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                    silver_parent_table='questions',
                                    silver_child_table='question_tags',
                                    cols=['Id', 'LastEditorUserId', 'OwnerUserId', 'PostTypeId', f'explode(tags) as tag', 'CreationDate', 'month_start', 'created_year', 'created_month', 'source_site', 'source_file', 'bronze_ingested_at'])
    if starts_on_step <= 3:
        # define excerpts, wiki, and tags in seperate dataframes and join them together to form the tags_data silver table, then create the silver table from the dataframe
        excerpts_df = create_silver_temp_table(spark=silver_spark_session,
                                                    bronze_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/',
                                                    bronze_file='Posts.parquet',
                                                    col_dtypes={'Body RENAME_TO ExcerptBody': 'string', 'CreationDate RENAME_TO ExcerptCreationDate': 'timestamp', 
                                                                'Id RENAME_TO ExcerptId': 'int', 'LastActivityDate RENAME_TO ExcerptLastActivityDate': 'timestamp', 
                                                                'LastEditDate RENAME_TO ExcerptLastEditDate': 'timestamp'},
                                                    filter_cond={'PostTypeId': [4]})
        wiki_df = create_silver_temp_table(spark=silver_spark_session,
                                                bronze_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/',
                                                bronze_file='Posts.parquet',
                                                col_dtypes={'Body RENAME_TO WikiBody': 'string', 'CreationDate RENAME_TO WikiCreationDate': 'timestamp', 
                                                            'Id RENAME_TO WikiId': 'int', 'LastActivityDate RENAME_TO WikiLastActivityDate': 'timestamp', 
                                                            'LastEditDate RENAME_TO WikiLastEditDate': 'timestamp'},
                                                filter_cond={'PostTypeId': [5]})
        tags_df = create_silver_temp_table(spark=silver_spark_session,
                                                bronze_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/',
                                                bronze_file='Tags.parquet',
                                                col_dtypes={'Id': 'int', 'TagName': 'string', 'Count': 'int', 'ExcerptPostId': 'int', 'WikiPostId': 'int', 
                                                            'source_site': 'string', 'source_file': 'string', 'ingested_at RENAME_TO bronze_ingested_at': 'timestamp'},
                                                filter_cond='')
        tags_data_df = join_dataframes(spark=silver_spark_session,
                                        dfs = [tags_df, excerpts_df, wiki_df],
                                        tmp_tbl_names = ['tags', 'excerpts', 'wiki'],
                                        sql_statement="""SELECT a.Id, a.TagName, a.Count, 
                                                                a.ExcerptPostId, b.ExcerptBody, b.ExcerptCreationDate, b.ExcerptLastActivityDate, b.ExcerptLastEditDate, 
                                                                a.WikiPostId, c.WikiBody, c.WikiCreationDate, c.WikiLastActivityDate, c.WikiLastEditDate,
                                                                a.source_site, a.source_file, a.bronze_ingested_at
                                                        FROM tags a
                                        
                                                            LEFT JOIN excerpts b
                                                            ON a.ExcerptPostId = b.ExcerptId
        
                                                            LEFT JOIN wiki c
                                                            ON a.WikiPostId = c.WikiId""")
        create_silver_table_from_df(spark=silver_spark_session,
                                        load_df=tags_data_df,
                                        silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                        silver_table_name='tags_data',
                                        partition_column='')
    if starts_on_step <= 4:
        # create silver calendar table for joining so we still report months where the count of a given tag is zero
        create_silver_derived_table(spark=silver_spark_session,
                                silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                silver_parent_table='questions',
                                silver_child_table='calendar',
                                subquery_cols=["explode(sequence(min(month_start), max(month_start), INTERVAL '1 MONTH')) as calendar_date"],
                                cols=["calendar_date", "year(calendar_date) as calendar_year", "month(calendar_date) as calendar_month"],
                                partition_column='')
    if starts_on_step <= 5:
        # create silver answers table
        answers_df_untagged = create_silver_temp_table(spark=silver_spark_session,
                                                            bronze_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/',
                                                            bronze_file='Posts.parquet',
                                                            col_dtypes={'Id': 'int', 'ParentId': 'int', 'Score': 'int', 'CreationDate': 'timestamp', 
                                                                        'ContentLicense': 'string', 'source_site': 'string', 
                                                                        'source_file': 'string', 'ingested_at RENAME_TO bronze_ingested_at': 'timestamp'},
                                                            filter_cond={'PostTypeId': [2]})
        questions_df = silver_spark_session.read.parquet('dbfs:/FileStore/users/basay2/stackoverflow/silver/questions.parquet')
        answers_df_tagged = join_dataframes(spark=silver_spark_session,
                                            dfs=[answers_df_untagged, questions_df], 
                                            tmp_tbl_names=['answers', 'questions'], 
                                            sql_statement=f"""SELECT a.*, date_trunc('month', a.CreationDate) as month_start, year(a.CreationDate) as created_year, month(a.CreationDate) as created_month,
                                                                                                                        (CASE WHEN b.AcceptedAnswerId is not null then 'Y' else 'N' end) as is_accepted
                                                                                                                FROM answers a
        
                                                                                                                LEFT OUTER JOIN questions b
                                                                                                                ON a.Id = b.AcceptedAnswerId""")
        create_silver_table_from_df(spark=silver_spark_session,
                                            load_df=answers_df_tagged,
                                            silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                            silver_table_name='answers')

          

if __name__ == '__main__':
    silver_prod_job(starts_on_step=1)