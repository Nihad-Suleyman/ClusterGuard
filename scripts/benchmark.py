"""Run same HDFS aggregation at three workload sizes, alternate engine order, verify equality."""
import argparse, csv, subprocess, time, pathlib, collections
ROOT=pathlib.Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser(); p.add_argument('--repeats',type=int,default=3); p.add_argument('--sizes',nargs='+',type=int,default=[100000,1000000,0]); a=p.parse_args()
if a.repeats<1 or any(n<0 for n in a.sizes): p.error('positive repetitions; sizes >=0 (0=full)')
def run(*args, capture=False): return subprocess.run(args,cwd=ROOT,check=True,text=True,stdout=subprocess.PIPE if capture else None).stdout
def cli(*args,capture=False): return run('docker','compose','exec','-T','client',*args,capture=capture)
def counts(path):
    result=collections.Counter()
    for line in cli('hdfs','dfs','-cat',path+'/part-*',capture=True).splitlines():
        k,v=line.rsplit('\t',1); result[k]+=int(v)
    return result
cli('bash','-lc','mkdir -p /tmp/cgclasses && javac -cp "$(hadoop classpath)" -d /tmp/cgclasses /project/src/EventCount.java && jar cf /tmp/EventCount.jar -C /tmp/cgclasses .')
cli('hdfs','dfs','-mkdir','-p','/clusterguard/bench')
with (ROOT/'artifacts/benchmark.csv').open('w',newline='') as f:
    w=csv.writer(f); w.writerow(['workload','lines','repeat','engine','seconds','lines_per_second','verified'])
    for n in a.sizes:
        tag=str(n) if n else 'full'; inp='/clusterguard/raw/HDFS.log'
        if n:
            local=ROOT/'data'/f'bench_{n}.log'; actual=0
            with (ROOT/'data/HDFS.log').open('rb') as src, local.open('wb') as dst:
                for i,line in enumerate(src):
                    if i>=n: break
                    dst.write(line); actual+=1
            if actual!=n: raise ValueError(f'Only {actual} lines available for {n}')
            inp=f'/clusterguard/bench/input_{tag}.log'; cli('hdfs','dfs','-put','-f','/project/data/'+local.name,inp)
        for r in range(1,a.repeats+1):
            times={}; outputs={}
            for engine in (['MapReduce','Spark'] if r%2 else ['Spark','MapReduce']):
                dest=f'/clusterguard/bench/{tag}_{engine}_{r}'; cli('hdfs','dfs','-rm','-r','-f',dest)
                start=time.perf_counter()
                if engine=='MapReduce': cli('hadoop','jar','/tmp/EventCount.jar','EventCount',inp,dest)
                else: run('bash','scripts/spark.sh','/project/src/aggregate.py',inp,dest)
                times[engine]=time.perf_counter()-start; outputs[engine]=counts(dest)
            if outputs['Spark']!=outputs['MapReduce']: raise RuntimeError('Aggregation mismatch')
            lines=sum(outputs['Spark'].values())
            if not lines: raise RuntimeError('Empty workload')
            for engine,seconds in times.items(): w.writerow([tag,lines,r,engine,round(seconds,3),round(lines/seconds,2),True])
            f.flush()
