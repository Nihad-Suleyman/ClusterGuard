"""Validation-only, nested training-size experiment for ClusterGuard v0.2."""
import argparse, csv, time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import HashingTF
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark import StorageLevel
from common import HEADER, BLOCK
p=argparse.ArgumentParser()
p.add_argument('--root',default='hdfs:///clusterguard')
p.add_argument('--out',default='/project/artifacts/learning_curve.csv')
p.add_argument('--repeats',type=int,default=1)
args=p.parse_args()
if args.repeats < 1: p.error('--repeats must be positive')
out=Path(args.out)
if out.exists(): raise FileExistsError(f'{out} exists; choose another --out to preserve previous results')
out.parent.mkdir(parents=True,exist_ok=True)
spark=SparkSession.builder.appName('ClusterGuard learning curve').getOrCreate()
spark.sparkContext.setLogLevel('WARN')
root=args.root.rstrip('/')
raw=spark.read.text(root+'/raw/HDFS.log')
parsed=raw.select('value',F.regexp_extract('value',HEADER,1).alias('level'),F.regexp_extract('value',HEADER,2).alias('component'),F.regexp_extract('value',r'^([0-9]{6} [0-9]{6})',1).alias('timestamp'),F.regexp_replace('value',HEADER,'').alias('message'))
# Simple deterministic template extraction; not a trained parser.
message=F.regexp_replace('message',BLOCK,'<BLOCK>')
message=F.regexp_replace(message,r'\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b','<IP>')
message=F.regexp_replace(message,r'\b\d+\b','<NUM>')
message=F.trim(F.regexp_replace(message,r'\s+',' '))
parsed=parsed.withColumn('event',F.concat_ws('|','level','component',message)).filter(F.col('level')!='').persist(StorageLevel.DISK_ONLY)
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
# Stateless hashing: no vocabulary learned from the test set.
features=HashingTF(inputCol='tokens',outputCol='features',numFeatures=4096).transform(joined.filter("split != 'test'")).select('block','label','rule','event_count','split','features').persist(StorageLevel.DISK_ONLY)
features.count()
parsed.unpersist(); joined.unpersist()
train=features.filter("split = 'train'")
validation=features.filter("split = 'validation'")
expected_train=train.count()
expected_val=validation.count()
if (expected_train,expected_val)!=(345192,115068):
    raise ValueError(f'Unexpected split sizes: {expected_train}, {expected_val}; verify dataset and split match original experiment')
evaluator=BinaryClassificationEvaluator(labelCol='label',rawPredictionCol='score',metricName='areaUnderPR',numBins=1000)
rows=[]
try:
    for repeat in range(1,args.repeats+1):
        # Independent hash from the original split; nested subsets within each repeat.
        ranked=train.withColumn('sample_bucket',F.pmod(F.xxhash64('block',F.lit(9000+repeat)),F.lit(10000)))
        for fraction in (0.01,0.05,0.10,0.25,0.50,1.00):
            if fraction==1 and repeat>1: continue  # full pool identical across repetitions
            subset=ranked.filter(F.col('sample_bucket')<round(fraction*10000)).drop('sample_bucket').persist(StorageLevel.DISK_ONLY)
            try:
                counts={r['label']:r['count'] for r in subset.groupBy('label').count().collect()}
                if set(counts)!={0.0,1.0}: raise ValueError('Both classes required')
                n=sum(counts.values())
                weighted=subset.withColumn('weight',F.when(F.col('label')==1,n/(2*counts[1.0])).otherwise(n/(2*counts[0.0])))
                print(f'TRAINING repeat={repeat} fraction={fraction} blocks={n}',flush=True)
                start=time.monotonic()
                model=DecisionTreeClassifier(weightCol='weight',maxDepth=6,seed=4836).fit(weighted)
                seconds=time.monotonic()-start
                scored=model.transform(validation).select('label',vector_to_array('probability')[1].alias('score')).persist(StorageLevel.DISK_ONLY)
                try:
                    threshold=0.95
                    positive=F.col('score')>=threshold
                    actual=F.col('label')==1
                    r=scored.agg(F.sum(F.when(positive & actual,1).otherwise(0)).alias('tp'),F.sum(F.when(positive & ~actual,1).otherwise(0)).alias('fp'),F.sum(F.when(~positive & actual,1).otherwise(0)).alias('fn')).first()
                    precision=r.tp/max(1,r.tp+r.fp); recall=r.tp/max(1,r.tp+r.fn)
                    f1=2*precision*recall/max(1e-15,precision+recall)
                    row=dict(repeat=repeat,fraction=fraction,training_blocks=n,training_anomalies=counts[1.0],validation_blocks=expected_val,threshold=threshold,precision=precision,recall=recall,f1=f1,pr_auc=evaluator.evaluate(scored),training_seconds=seconds)
                    rows.append(row); print('RESULT:',row,flush=True)
                finally: scored.unpersist()
            finally: subset.unpersist()
    tmp=out.with_suffix(out.suffix+'.tmp')
    with tmp.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
    tmp.replace(out)
    print(f'Saved {out}',flush=True)
finally:
    features.unpersist()
    spark.stop()
