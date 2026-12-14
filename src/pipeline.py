"""Historical log analytics, block-level classification, and export of small dashboard tables."""
import argparse, json, os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import HashingTF
from pyspark.ml.classification import LogisticRegression, DecisionTreeClassifier, RandomForestClassifier
from pyspark import StorageLevel
import time
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from common import HEADER, BLOCK
p=argparse.ArgumentParser(); p.add_argument('--root',default='hdfs:///clusterguard'); p.add_argument('--out',default='/project/artifacts'); args=p.parse_args()
spark=SparkSession.builder.appName('ClusterGuard analytics').getOrCreate(); spark.sparkContext.setLogLevel('WARN')
root=args.root.rstrip('/'); out=Path(args.out); out.mkdir(parents=True,exist_ok=True)
def export(df,name):
    # Only use for bounded, aggregated tables.
    import csv
    with (out/(name+'.csv')).open('w',newline='') as f:
        w=csv.writer(f); w.writerow(df.columns); w.writerows([list(r) for r in df.collect()])
raw=spark.read.text(root+'/raw/HDFS.log')
parsed=raw.select('value',F.regexp_extract('value',HEADER,1).alias('level'),F.regexp_extract('value',HEADER,2).alias('component'),F.regexp_extract('value',r'^([0-9]{6} [0-9]{6})',1).alias('timestamp'),F.regexp_replace('value',HEADER,'').alias('message'))
quality=parsed.agg(F.count('*').alias('lines'),F.sum(F.when(F.col('level')=='',1).otherwise(0)).alias('unparsed')); export(quality,'hdfs_quality')
# Simple deterministic template extraction; not a trained parser.
message=F.regexp_replace('message',BLOCK,'<BLOCK>')
message=F.regexp_replace(message,r'\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b','<IP>')
message=F.regexp_replace(message,r'\b\d+\b','<NUM>')
message=F.trim(F.regexp_replace(message,r'\s+',' '))
parsed=parsed.withColumn('event',F.concat_ws('|','level','component',message)).filter(F.col('level')!='').persist(StorageLevel.DISK_ONLY)
export(parsed.groupBy('event').count().orderBy(F.desc('count')).limit(100),'hdfs_events')
export(parsed.groupBy('level').count(),'hdfs_levels')
export(parsed.groupBy(F.substring('timestamp',1,6).alias('date'),F.substring('timestamp',8,2).alias('hour')).count().orderBy('date','hour'),'hdfs_hourly')
# Each unique block referenced in a log line receives that event.
blocks=parsed.withColumn('block',F.explode(F.array_distinct(F.regexp_extract_all('value',F.lit(BLOCK),0))))
# Timestamp resolution is one second; event string breaks ties deterministically (not exact source order).
seq=blocks.groupBy('block').agg(F.sort_array(F.collect_list(F.struct('timestamp','event'))).alias('ordered'),F.max(F.when(F.col('level').isin('WARN','ERROR','FATAL'),1).otherwise(0)).alias('rule'),F.count('*').alias('event_count'))
seq=seq.withColumn('events',F.transform('ordered',lambda x:x['event'])).withColumn('transitions',F.expr("CASE WHEN size(events)>1 THEN transform(sequence(1, size(events)-1), i -> concat(element_at(events,i), ' -> ', element_at(events,i+1))) ELSE array() END")).withColumn('transitions',F.when(F.size('events')>1,F.col('transitions')).otherwise(F.array().cast('array<string>'))).drop('ordered')
# Prefix unigrams and adjacent bigrams to distinguish their feature identities.
seq=seq.withColumn('tokens',F.concat(F.transform('events',lambda x:F.concat(F.lit('E:'),x)),F.transform('transitions',lambda x:F.concat(F.lit('T:'),x))))
labels=spark.read.option('header',True).csv(root+'/raw/anomaly_label.csv').select(F.col('BlockId').alias('block'),F.col('Label').alias('status')).filter(F.col('status').isin('Normal','Anomaly')).distinct()
if labels.groupBy('block').count().filter('count > 1').limit(1).count(): raise ValueError('Conflicting labels')
joined=seq.join(labels,'block').withColumn('label',F.when(F.col('status')=='Anomaly',1.0).otherwise(0.0)).withColumn('bucket',F.pmod(F.xxhash64('block','status',F.lit(4836)),F.lit(10000))).withColumn('split',F.when(F.col('bucket')<6000,'train').when(F.col('bucket')<8000,'validation').otherwise('test')).drop('bucket').persist(StorageLevel.DISK_ONLY)
export(joined.groupBy('split','status').count(),'split_counts')
export(joined.agg(F.count('*').alias('matched_blocks')),'matched_blocks')
export(labels.groupBy('status').count(),'label_counts')
export(labels.join(joined.select('block'),'block','left_anti').groupBy('status').count(),'unmatched_labels')
# Stateless hashing: no vocabulary learned from the test set.
features=HashingTF(inputCol='tokens',outputCol='features',numFeatures=4096).transform(joined).select('block','label','rule','event_count','split','features').persist(StorageLevel.DISK_ONLY)
features.count()
parsed.unpersist(); joined.unpersist()
train=features.filter("split = 'train'"); validation=features.filter("split = 'validation'"); test=features.filter("split = 'test'")
for name,d in [('train',train),('validation',validation),('test',test)]:
    if d.select('label').distinct().count()!=2: raise ValueError(name+' needs both classes; use complete data')
counts={r['label']:r['count'] for r in train.groupBy('label').count().collect()}; total=sum(counts.values())
weighted=train.withColumn('weight',F.when(F.col('label')==1,total/(2*counts[1.0])).otherwise(total/(2*counts[0.0])))
def metrics(d, prediction, score):
    r=d.agg(*[F.sum(F.when(cond,1).otherwise(0)).alias(k) for k,cond in [('tp',(F.col('label')==1)&(F.col(prediction)==1)),('fp',(F.col('label')==0)&(F.col(prediction)==1)),('fn',(F.col('label')==1)&(F.col(prediction)==0)),('tn',(F.col('label')==0)&(F.col(prediction)==0))]]).first().asDict()
    precision=r['tp']/max(1,r['tp']+r['fp']); recall=r['tp']/max(1,r['tp']+r['fn']); f1=2*precision*recall/max(1e-15,precision+recall)
    auc=BinaryClassificationEvaluator(labelCol='label',rawPredictionCol=score,metricName='areaUnderPR',numBins=1000).evaluate(d)
    return dict(**r,precision=precision,recall=recall,f1=f1,pr_auc=auc)
# Select model and decision threshold using validation data only.
# Fixed candidate hyperparameters avoid an expensive search on a laptop.
candidates={
    'spark_logistic_regression': LogisticRegression(weightCol='weight',maxIter=30,regParam=0.01),
    'spark_decision_tree': DecisionTreeClassifier(weightCol='weight',maxDepth=6,seed=4836),
    'spark_random_forest': RandomForestClassifier(weightCol='weight',numTrees=20,maxDepth=6,seed=4836),
}
thresholds=[i/20 for i in range(1,20)]
rows=[]; winner=None; best_key=None; selected=None
for name,estimator in candidates.items():
    print('TRAINING:',name,flush=True)
    start=time.monotonic(); model=estimator.fit(weighted); elapsed=time.monotonic()-start
    scored=model.transform(validation).select('label',vector_to_array('probability')[1].alias('score')).persist(StorageLevel.DISK_ONLY)
    auc=BinaryClassificationEvaluator(labelCol='label',rawPredictionCol='score',metricName='areaUnderPR',numBins=1000).evaluate(scored)
    expressions=[F.sum('label').alias('positives')]
    for i,t in enumerate(thresholds):
        expressions.extend([F.sum(F.when((F.col('score')>=t)&(F.col('label')==1),1).otherwise(0)).alias('tp'+str(i)),F.sum(F.when(F.col('score')>=t,1).otherwise(0)).alias('pp'+str(i))])
    stats=scored.agg(*expressions).first().asDict()
    options=[]
    for i,t in enumerate(thresholds):
        tp=stats['tp'+str(i)]; pp=stats['pp'+str(i)]; precision=tp/max(1,pp); recall=tp/max(1,stats['positives']); f1=2*precision*recall/max(1e-15,precision+recall)
        options.append((f1,t,precision,recall))
    f1,t,precision,recall=max(options,key=lambda x:(x[0],x[2],x[1]))
    row=dict(model=name,threshold=t,precision=precision,recall=recall,f1=f1,pr_auc=auc,training_seconds=elapsed)
    rows.append(row); print('VALIDATION:',row,flush=True)
    key=(f1,auc)
    if best_key is None or key>best_key: best_key=key; winner=model; selected=row
    scored.unpersist()
import csv
with (out/'validation_models.csv').open('w',newline='') as f:
    w=csv.DictWriter(f,fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
(out/'selected_model.json').write_text(json.dumps(selected,indent=2))
winner.write().overwrite().save(root+'/results/model')
pred=winner.transform(test).withColumn('score',vector_to_array('probability')[1]).withColumn('prediction',(F.col('score')>=selected['threshold']).cast('double')).persist(StorageLevel.DISK_ONLY)
results={'rule_baseline':metrics(pred.withColumn('rule_score',F.col('rule').cast('double')),'rule','rule_score'),selected['model']:metrics(pred,'prediction','score')}
(out/'metrics.json').write_text(json.dumps(results,indent=2))
pred.select('block','label','rule','prediction','score','event_count').write.mode('overwrite').parquet(root+'/results/test_predictions')
export(pred.select('block','label','rule','prediction','score','event_count').orderBy(F.desc('score')).limit(500),'top_anomalies')
features.unpersist(); pred.unpersist()
# BGL first field is alert tag; '-' is non-alert. Analyze separately.
bgl=spark.read.text(root+'/raw/BGL.log').select(F.split(F.trim('value'),r'\s+').alias('fields')).select(F.col('fields')[0].alias('alert'),F.col('fields')[4].alias('date'),F.col('fields')[8].alias('severity'))
export(bgl.groupBy('alert').count().orderBy(F.desc('count')).limit(100),'bgl_alerts')
export(bgl.groupBy('severity').count().orderBy(F.desc('count')).limit(100),'bgl_severity')
spark.stop()
