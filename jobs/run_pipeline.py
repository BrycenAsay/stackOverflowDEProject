from pipeline.bronze import convert_xml_to_parquet

def bronze_dev_job():
    convert_xml_to_parquet(source_site='stackOverflow.datascience', 
                           xml_dir='raw/', 
                           xml_fname='Posts.xml', 
                           parquet_dir='bronze/', 
                           parquet_fname='Posts.parquet', 
                           column_names=['AcceptedAnswerId', 'AnswerCount', 'Body', 'ClosedDate', 'CommentCount', 'CommunityOwnedDate', 'ContentLicense', 
                            'CreationDate', 'DeletionDate', 'FavoriteCount', 'Id', 'LastActivityDate', 'LastEditDate', 'LastEditorDisplayName', 
                            'LastEditorUserId', 'OwnerDisplayName', 'OwnerUserId', 'ParentId', 'PostTypeId', 'Score', 'Tags', 'Title', 'ViewCount'])
    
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
    
if __name__ == '__main__':
    bronze_prod_job()