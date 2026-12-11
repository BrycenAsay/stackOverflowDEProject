from pipeline.bronze import convert_xml_to_parquet
from pipeline.silver import create_silver_table, create_silver_derived_table

#----------------------------- DEV JOBS ------------------------------------#

def bronze_dev_job():
    convert_xml_to_parquet(source_site='stackOverflow.datascience', 
                           xml_dir='raw/', 
                           xml_fname='Posts.xml', 
                           parquet_dir='bronze/', 
                           parquet_fname='Posts.parquet', 
                           column_names=['AcceptedAnswerId', 'AnswerCount', 'Body', 'ClosedDate', 'CommentCount', 'CommunityOwnedDate', 'ContentLicense', 
                            'CreationDate', 'DeletionDate', 'FavoriteCount', 'Id', 'LastActivityDate', 'LastEditDate', 'LastEditorDisplayName', 
                            'LastEditorUserId', 'OwnerDisplayName', 'OwnerUserId', 'ParentId', 'PostTypeId', 'Score', 'Tags', 'Title', 'ViewCount'])
    
def silver_dev_job():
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

#----------------------------- PROD JOBS ------------------------------------#

def bronze_prod_job():
    convert_xml_to_parquet(source_site='stackOverflow.stackOverflow', 
                           xml_dir='dbfs:/FileStore/users/basay2/stackoverflow/raw/', 
                           xml_fname='Tags.xml', 
                           parquet_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/', 
                           parquet_fname='Tags.parquet', 
                           column_names=['Id', 'TagName', 'Count', 'ExcerptPostId', 'WikiPostId', 'IsModeratorOnly', 'IsRequired'])
    convert_xml_to_parquet(source_site='stackOverflow.datascience', 
                           xml_dir='dbfs:/FileStore/users/basay2/stackoverflow/raw/', 
                           xml_fname='Posts.xml.bz2', 
                           parquet_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/', 
                           parquet_fname='Posts.parquet', 
                           column_names=['AcceptedAnswerId', 'AnswerCount', 'Body', 'ClosedDate', 'CommentCount', 'CommunityOwnedDate', 'ContentLicense', 
                            'CreationDate', 'DeletionDate', 'FavoriteCount', 'Id', 'LastActivityDate', 'LastEditDate', 'LastEditorDisplayName', 
                            'LastEditorUserId', 'OwnerDisplayName', 'OwnerUserId', 'ParentId', 'PostTypeId', 'Score', 'Tags', 'Title', 'ViewCount'])
    
def silver_prod_job():
    create_silver_table(bronze_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/',
                        bronze_file='Posts.parquet',
                        silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                        silver_table_name='questions',
                        col_dtypes={'AcceptedAnswerId': 'int', 'AnswerCount': 'int', 'ClosedDate': 'timestamp', 'CommentCount': 'int', 
                                    'ContentLicense': 'string', 'CreationDate': 'timestamp', 'Id': 'int', 'LastActivityDate': 'timestamp', 
                                    'LastEditDate': 'timestamp', 'LastEditorUserId': 'int', 'OwnerUserId': 'int', 'PostTypeId': 'int', 
                                    'Score': 'int', 'Title': 'string', 'ViewCount': 'int', 
                                    'source_site': 'string', 'source_file': 'string', 'ingested_at RENAME_TO bronze_ingested_at': 'timestamp'},
                        filter_cond={'PostTypeId': [1]})
    create_silver_derived_table(silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                silver_parent_table='questions',
                                silver_child_table='question_tags',
                                cols=['Id', 'LastEditorUserId', 'OwnerUserId', 'PostTypeId', 'CreationDate', 'month_start', 'created_year', 'created_month', 'source_site', 'source_file', 'bronze_ingested_at']) 

if __name__ == '__main__':
    silver_prod_job()