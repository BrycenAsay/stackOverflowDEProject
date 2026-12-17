from pipeline.bronze import convert_xml_to_parquet
from pipeline.silver import create_silver_table, create_silver_derived_table, create_silver_temp_table, create_silver_table_from_df
from pipeline.gold import create_gold_table, create_gold_derived_table, create_gold_temp_table, create_gold_table_from_df
from pipeline.utils import join_dataframes
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def bronze_prod_job():
    # create bronze prod spark session
    bronze_spark_session = (
        SparkSession.builder
            .appName("Bronze Prod Job")
            .getOrCreate()
    )
    # create the bronze tags table
    convert_xml_to_parquet(spark=bronze_spark_session,
                           source_site='stackOverflow.stackOverflow', 
                           xml_dir='dbfs:/FileStore/users/basay2/stackoverflow/raw/', 
                           xml_fname='Tags.xml', 
                           parquet_dir='dbfs:/FileStore/users/basay2/stackoverflow/bronze/', 
                           parquet_fname='Tags.parquet', 
                           column_names=['Id', 'TagName', 'Count', 'ExcerptPostId', 'WikiPostId', 'IsModeratorOnly', 'IsRequired'])
    # create the bronze posts table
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
    # create the silver prod spark session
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
    if starts_on_step <= 6:
        # update the tags in question_tags with the consolidate tag from tags_consolidate.csv
        tags_to_consolidate = silver_spark_session.read.csv('dbfs:/FileStore/users/basay2/stackoverflow/silver/tags_consolidate.csv', header=True)
        questions_tags_df_raw = silver_spark_session.read.parquet('dbfs:/FileStore/users/basay2/stackoverflow/silver/question_tags.parquet')
        questions_tags_df_map = join_dataframes(spark=silver_spark_session,
                                            dfs=[questions_tags_df_raw, tags_to_consolidate], 
                                            tmp_tbl_names=['questions_tags', 'tags_to_consolidate'], 
                                            sql_statement=f"""SELECT DISTINCT a.Id
                                                             ,a.LastEditorUserId
                                                             ,a.OwnerUserId
                                                             ,a.PostTypeId
                                                             ,b.canonical_tag as tag
                                                             ,a.CreationDate
                                                             ,a.month_start
                                                             ,a.source_site
                                                             ,a.source_file
                                                             ,a.bronze_ingested_at
                                                             ,a.created_year
                                                             ,a.created_month
                                                              FROM questions_tags a
        
                                                              INNER JOIN tags_to_consolidate b
                                                              ON (a.tag = b.source_tag
                                                              OR a.tag = b.canonical_tag)
                                                              
                                                              UNION ALL
                                                              
                                                              SELECT a.Id
                                                             ,a.LastEditorUserId
                                                             ,a.OwnerUserId
                                                             ,a.PostTypeId
                                                             ,a.tag as tag
                                                             ,a.CreationDate
                                                             ,a.month_start
                                                             ,a.source_site
                                                             ,a.source_file
                                                             ,a.bronze_ingested_at
                                                             ,a.created_year
                                                             ,a.created_month
                                                              FROM questions_tags a
        
                                                              LEFT ANTI JOIN tags_to_consolidate b
                                                              ON (a.tag = b.source_tag
                                                              OR a.tag = b.canonical_tag)""")
        create_silver_table_from_df(spark=silver_spark_session,
                                            load_df=questions_tags_df_map,
                                            silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                            silver_table_name='question_tags')

def gold_prod_job(starts_on_step=1):
    # Create gold spark session
    gold_spark_session = (
            SparkSession.builder
                .appName("Gold Prod Job")
                .getOrCreate()
            )
    if starts_on_step <= 1:
        # Create the base gold question_share table
        questions_count = create_gold_temp_table(spark=gold_spark_session,
                                                    read_dir = 'dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                                    read_file='questions.parquet',
                                                    cols=['month_start', 'Id'],
                                                    group_by_cols=['month_start'],
                                                    agg_cols=[F.count_distinct('Id').alias('question_count')])
        tags_count = create_gold_temp_table(spark=gold_spark_session,
                                                        read_dir = 'dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                                        read_file='question_tags.parquet',
                                                        cols=['month_start', 'tag', 'Id'],
                                                        group_by_cols=['month_start', 'tag'],
                                                        agg_cols=[F.count_distinct('Id').alias('tag_count')])
        calendar_table = gold_spark_session.read.parquet('dbfs:/FileStore/users/basay2/stackoverflow/silver/calendar.parquet')
        tags_cal_data = create_gold_temp_table(spark=gold_spark_session,
                                                            read_dir = 'dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                                            read_file='question_tags.parquet',
                                                            cols=['month_start', 'tag'],
                                                            group_by_cols=['tag'],
                                                            agg_cols=[F.min('month_start').alias('first_appearance')])
        question_share = join_dataframes(spark=gold_spark_session,
                                            dfs=[calendar_table, tags_cal_data, questions_count, tags_count],
                                            tmp_tbl_names=['calendar', 'tags_cal', 'questions_count', 'tags_count'],
                                            sql_statement="""SELECT cal.calendar_date as month_start, 
                                                                    tgcl.tag, 
                                                                    COALESCE(tcnt.tag_count, 0) as tag_count,
                                                                    qcnt.question_count,
                                                                    ROUND((COALESCE(tcnt.tag_count, 0) / qcnt.question_count) * 100, 2) as share_of_questions
                                                            FROM calendar cal

                                                            INNER JOIN tags_cal tgcl
                                                            ON cal.calendar_date >= tgcl.first_appearance
                                                            
                                                            LEFT OUTER JOIN questions_count qcnt
                                                            ON cal.calendar_date = qcnt.month_start
                                                            
                                                            LEFT OUTER JOIN tags_count tcnt
                                                            ON cal.calendar_date = tcnt.month_start
                                                            AND tgcl.tag = tcnt.tag
                                                            """)
        create_gold_table_from_df(spark=gold_spark_session,
                                    df=question_share,
                                    silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                    silver_file='question_tags.parquet',
                                    gold_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                    gold_table_name='question_share',
                                    extra_cols=['dense_rank(share_of_questions) OVER (PARTITION BY month_start ORDER BY share_of_questions DESC) as nth_highest_question_share',
                                                'ROUND(share_of_questions - lag(share_of_questions) OVER (PARTITION BY tag ORDER BY month_start ASC), 2) as month_change',
                                                'ROUND((share_of_questions - lag(share_of_questions) OVER (PARTITION BY tag ORDER BY month_start ASC)) / nullif(lag(share_of_questions) OVER (PARTITION BY tag ORDER BY month_start ASC), 0) * 100, 2) as month_precent_change'],
                                    agg_verify_col={'tag_count':F.sum('tag_count')})      
    if starts_on_step <= 2:
        # Create vizulization to show the total question count per month
        create_gold_derived_table(spark=gold_spark_session,
                                    gold_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                    gold_parent_table='question_share',
                                    gold_child_table='viz_question_count_by_month',
                                    cols=['month_start', 'question_count'],
                                    agg_verify_col={'month_start': F.count_distinct('month_start')},
                                    sel_distinct=True)
        # Add rolling yearly average of question count and write the added column to the same vizulization table
        create_gold_derived_table(spark=gold_spark_session,
                                        gold_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                        gold_parent_table='viz_question_count_by_month',
                                        gold_child_table='viz_question_count_by_month',
                                        cols=['month_start', 'question_count', 'AVG(question_count) OVER (ORDER BY month_start ROWS BETWEEN 11 PRECEDING AND CURRENT ROW) as rolling_yearly_avg'],
                                        agg_verify_col={'month_start': F.count_distinct('month_start')},
                                        sel_distinct=True)
    if starts_on_step <= 3:
        # Create visualization table to show the total question count per month
        create_gold_derived_table(spark=gold_spark_session,
                                        gold_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                        gold_parent_table='question_share',
                                        gold_child_table='viz_top_ten_yearly_share',
                                        cols=['year(month_start) as created_year', 'tag', 'tag_count', 'question_count'],
                                        agg_cols=[F.sum('tag_count').alias('yearly_tag_count'), F.sum('question_count').alias('yearly_question_count'), (F.round((F.sum('tag_count') / F.sum('question_count')) * 100, 2)).alias('yearly_share_of_questions')],
                                        group_by_cols=['created_year', 'tag'],
                                        agg_verify_col={'tag,year(month_start) as created_year': F.count_distinct('tag', 'created_year')},
                                        filter_cond={'tag': ['advice', 'best-practices', 'tooling-recommendation']},
                                        filter_cond_not={'tag': True})
        # Add rolling yearly average of question count and write the added column to the same visualization table
        all_rankings = create_gold_temp_table(spark=gold_spark_session,
                                            read_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                            read_file='viz_top_ten_yearly_share.parquet',
                                            cols=['created_year', 'tag', 'yearly_tag_count', 'yearly_question_count', 'yearly_share_of_questions', 
                                                'ROW_NUMBER() OVER (PARTITION BY created_year ORDER BY yearly_share_of_questions DESC, yearly_tag_count DESC) as top_nth_tag_by_share'])
        tags_that_were_top_ten = all_rankings.filter(F.col('top_nth_tag_by_share') < 11)
        only_top_ten_rankings = join_dataframes(spark=gold_spark_session,
                                                dfs=[all_rankings, tags_that_were_top_ten],
                                                tmp_tbl_names=['all_rankings', 'tag_top_ten'],
                                                sql_statement="""SELECT created_year, tag, yearly_tag_count, yearly_question_count, yearly_share_of_questions, 
                                                                        (CASE WHEN top_nth_tag_by_share < 11 THEN top_nth_tag_by_share ELSE 11 END) as top_nth_tag_by_share FROM all_rankings a
                                                
                                                                    WHERE EXISTS (SELECT 1 FROM tag_top_ten b
                                                                                WHERE a.tag = b.tag)""")
        create_gold_table_from_df(spark=gold_spark_session,
                                            df=only_top_ten_rankings,
                                            gold_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                            gold_table_name='viz_top_ten_yearly_share')
    if starts_on_step <= 4:
        # Add a viz table that has a yearly average of share of questions count and filter to top technologies
        create_gold_derived_table(spark=gold_spark_session,
                                        gold_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                        gold_parent_table='question_share',
                                        gold_child_table='viz_top_ten_share_detail',
                                        cols=['month_start', 'tag', 'share_of_questions', 'AVG(share_of_questions) OVER (PARTITION BY tag ORDER BY month_start ROWS BETWEEN 11 PRECEDING AND CURRENT ROW) as rolling_yearly_avg'],
                                        filter_cond={'tag': ['python', 'javascript', 'java', 'c', 'c#', 'c++', 'flutter', 'css', 'typescript', 'ios', 'reactjs', '.net', 'asp.net', 'jquery', 'sql-server', 'php', 'rust', 'next.js', 'swiftui', 'selenium', 'discord', 'mongoose', 'pandas']},
                                        early_filter=True,
                                        agg_verify_col={"month_start,tag": F.count_distinct('month_start', 'tag')})
    if starts_on_step <= 5:
        # Create AI Effect Heatmap Table
        pre_ai_window = create_gold_temp_table(spark=gold_spark_session,
                                                read_dir = 'dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                                read_file='question_share.parquet',
                                                cols=["concat(year(month_start), ' Q', quarter(month_start)) as created_quarter", 'tag', 'tag_count', 'question_count', 
                                                        'SUM(tag_count)  OVER (PARTITION BY tag) as total_tag_count', 
                                                        '(SUM(tag_count)  OVER (PARTITION BY tag) / SUM(question_count)  OVER (PARTITION BY tag)) as total_question_share'],
                                                agg_cols=[F.sum('tag_count').alias('tag_count'), F.sum('question_count').alias('question_count'), (F.sum('tag_count') / F.sum('question_count')).alias('share_of_questions')],
                                                group_by_cols=['created_quarter', 'tag', 'total_tag_count', 'total_question_share'],
                                                filter_cond={'month_start': "BETWEEN '2020-10-01' AND '2022-09-01'"},
                                                filter_early=True)
        post_ai_window = create_gold_temp_table(spark=gold_spark_session,
                                                    read_dir = 'dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                                    read_file='question_share.parquet',
                                                    cols=["concat(year(month_start), ' Q', quarter(month_start)) as created_quarter", 'tag', 'tag_count', 'question_count', 
                                                            'SUM(tag_count)  OVER (PARTITION BY tag) as total_tag_count',
                                                            '(SUM(tag_count)  OVER (PARTITION BY tag) / SUM(question_count) OVER (PARTITION BY tag)) as total_question_share'],
                                                    agg_cols=[F.sum('tag_count').alias('tag_count'), F.sum('question_count').alias('question_count'), (F.sum('tag_count') / F.sum('question_count')).alias('share_of_questions')],
                                                    group_by_cols=['created_quarter', 'tag',  'total_tag_count', 'total_question_share'],
                                                    filter_cond={'month_start': "BETWEEN '2024-10-01' AND '2026-09-01'"},
                                                    filter_early=True)
        pre_vs_post_ai = join_dataframes(spark=gold_spark_session,
                                            dfs=[pre_ai_window, post_ai_window],
                                            tmp_tbl_names=['pre_ai', 'post_ai'],
                                            sql_statement="""WITH pre AS (SELECT DISTINCT tag, total_tag_count as pre_tag_count, total_question_share as pre_share FROM pre_ai),

                                                            post AS (SELECT DISTINCT tag, total_tag_count as post_tag_count, total_question_share as post_share FROM post_ai),

                                                            change AS (
                                                            SELECT COALESCE(pre.tag, post.tag)          AS tag,
                                                                COALESCE(pre.pre_tag_count, 0)       AS pre_tag_count,
                                                                COALESCE(post.post_tag_count, 0)     AS post_tag_count,
                                                                COALESCE(pre.pre_share, 0)           AS pre_share,
                                                                COALESCE(post.post_share, 0)         AS post_share,
                                                                LOG2((COALESCE(post.post_share, 0) + 1e-6) / (COALESCE(pre.pre_share, 0) + 1e-6)) AS post_ai_change
                                                            FROM pre
                                                            FULL OUTER JOIN post ON pre.tag = post.tag
                                                            WHERE (COALESCE(pre.pre_tag_count, 0) >= 10000
                                                            OR COALESCE(post.post_tag_count, 0) >= 10000)
                                                            AND COALESCE(pre.tag, post.tag) NOT IN ('advice','best-practices','tooling-recommendation','language-lawyer','web','artificial-intelligence',
                                                            'data-visualization','arrays','string','list','dictionary','loops','for-loop','while-loop','if-statement','function','class','object','variables',
                                                            'sorting','algorithm','recursion','oop','performance','debugging','exception','multithreading','database', 'dataframe', 'csv')
                                                        ),

                                                            ranked AS (
                                                                SELECT *,
                                                                    ROW_NUMBER() OVER (ORDER BY post_ai_change DESC) AS gain_rank,
                                                                    ROW_NUMBER() OVER (ORDER BY post_ai_change ASC)  AS loss_rank
                                                                FROM change
                                                        ),

                                                            selected AS (
                                                                SELECT tag,
                                                                    pre_share,
                                                                    post_ai_change,
                                                                    gain_rank,
                                                                    loss_rank,
                                                                    CASE WHEN gain_rank <= 10 THEN 'gainer' ELSE 'loser' END AS change_group
                                                                FROM ranked
                                                                WHERE gain_rank <= 10 OR loss_rank <= 10
                                                        ),

                                                            quarterly AS (
                                                                SELECT created_quarter, tag, tag_count, question_count FROM pre_ai
                                                                UNION ALL
                                                                SELECT created_quarter, tag, tag_count, question_count FROM post_ai
                                                        )
                                                        
                                                        SELECT  q.created_quarter,
                                                                s.tag,
                                                                s.change_group,
                                                                s.gain_rank,
                                                                s.loss_rank,
                                                                s.post_ai_change,
                                                                q.tag_count,
                                                                q.question_count,
                                                                q.tag_count / q.question_count AS quarter_share,
                                                                LOG2((q.tag_count / q.question_count + 1e-6) / (s.pre_share + 1e-6)) AS share_vs_pre_baseline
                                                                FROM selected s
                                                                JOIN quarterly q
                                                                ON s.tag = q.tag
                                                                ORDER BY s.change_group,
                                                                        CASE WHEN s.change_group = 'gainer' THEN s.gain_rank ELSE s.loss_rank END,
                                                                        q.created_quarter
                                                        """)
        create_gold_table_from_df(spark=gold_spark_session,
                                    df=pre_vs_post_ai,
                                    gold_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                    gold_table_name='viz_top_twenty_ai_impacts')
    if starts_on_step <= 6:
        # Create average unanswered questions and time to response viz table
        questions = create_gold_temp_table(spark=gold_spark_session,
                                                            read_dir = 'dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                                            read_file='questions.parquet',
                                                            cols=['month_start', 'Id', 'CAST(CreationDate as long) / 60 as unix_minutes'])
        answers = create_gold_temp_table(spark=gold_spark_session,
                                                    read_dir = 'dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                                    read_file='answers.parquet',
                                                    cols=['ParentId as QuestionId', 'CAST(CreationDate as long) / 60 as unix_minutes'],
                                                    group_by_cols=['QuestionId'],
                                                    agg_cols=[F.min('unix_minutes').alias('fastest_response_seconds')])
        calendar_table = gold_spark_session.read.parquet('dbfs:/FileStore/users/basay2/stackoverflow/silver/calendar.parquet')
        median_response_time = join_dataframes(spark=gold_spark_session,
                                                    dfs=[calendar_table, questions, answers],
                                                    tmp_tbl_names=['calendar', 'questions', 'answers'],
                                                    sql_statement="""WITH full_query AS (SELECT cal.calendar_date as month_start,
                                                                    COUNT(DISTINCT qst.Id) as total_questions,
                                                                    SUM(CASE WHEN ans.QuestionId is NULL THEN 1 ELSE 0 END) as total_unanswered_questions,
                                                                    (CASE WHEN COUNT(DISTINCT qst.Id) > 0 THEN SUM(CASE WHEN ans.QuestionId is NULL THEN 1 ELSE 0 END) / COUNT(DISTINCT qst.Id)
                                                                                                            ELSE Null END) as percent_unanswered_questions,
                                                                    median(ans.fastest_response_seconds - qst.unix_minutes) / 60 as hours_median_response
                                                                    FROM calendar cal

                                                                    LEFT JOIN questions qst
                                                                    ON cal.calendar_date = qst.month_start
        
                                                                    LEFT JOIN answers ans
                                                                    ON qst.Id = ans.QuestionId

                                                                    GROUP BY cal.calendar_date)

                                                                    SELECT *, (CASE WHEN total_questions > 0 THEN SUM(total_unanswered_questions) OVER (ORDER BY month_start ROWS BETWEEN 11 PRECEDING AND CURRENT ROW) 
                                                                    / SUM(total_questions) OVER (ORDER BY month_start ROWS BETWEEN 11 PRECEDING AND CURRENT ROW) 
                                                                    ELSE Null END) as rolling_percent_unanswered_questions

                                                                    FROM full_query
                                                                    """)
        create_gold_table_from_df(spark=gold_spark_session,
                                        df=median_response_time,
                                        silver_dir='dbfs:/FileStore/users/basay2/stackoverflow/silver/',
                                        silver_file = 'questions.parquet',
                                        gold_dir='dbfs:/FileStore/users/basay2/stackoverflow/gold/',
                                        gold_table_name='viz_responses_answers',
                                        agg_verify_col={'total_questions': F.sum('total_questions')})

if __name__ == '__main__':
    gold_prod_job(starts_on_step=6)