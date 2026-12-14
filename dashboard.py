from pathlib import Path
import json
import pandas as pd
import streamlit as st
A=Path(__file__).parent/'artifacts'
st.set_page_config(page_title='ClusterGuard',page_icon='🛡️',layout='wide')
st.title('ClusterGuard | Distributed log intelligence')
st.caption('Historical HDFS & BGL analysis • Hadoop / YARN / Spark • measured results only')
def table(name):
    path=A/(name+'.csv'); return pd.read_csv(path) if path.exists() else None
def obj(name):
    path=A/(name+'.json'); return json.loads(path.read_text()) if path.exists() else None
def bar(name,key):
    df=table(name)
    if df is None: st.info('Run the analytics pipeline to populate this view.'); return
    st.bar_chart(df.head(25).set_index(key)['count']); st.dataframe(df,hide_index=True)
page=st.sidebar.radio('Explore',['System overview','Anomaly detection','BGL alerts','Performance','Fault tolerance'])
if page=='System overview':
    q=table('hdfs_quality'); m=table('matched_blocks')
    c1,c2,c3=st.columns(3); c1.metric('HDFS log lines',f"{int(q.lines.iloc[0]):,}" if q is not None else '—'); c2.metric('Unparsed lines',f"{int(q.unparsed.iloc[0]):,}" if q is not None else '—'); c3.metric('Labeled blocks',f"{int(m.matched_blocks.iloc[0]):,}" if m is not None else '—')
    st.subheader('Log levels'); bar('hdfs_levels','level'); st.subheader('Frequent event templates'); bar('hdfs_events','event')
    h=table('hdfs_hourly')
    if h is not None:
        h['time']=h.date.astype(str).str.zfill(6)+' '+h.hour.astype(str).str.zfill(2)+':00'; st.line_chart(h.set_index('time')['count'])
elif page=='Anomaly detection':
    m=obj('metrics'); split=table('split_counts')
    if m is None: st.info('No evaluated models yet. Run src/pipeline.py.'); st.stop()
    df=pd.DataFrame(m).T; st.subheader('Held-out block evaluation'); st.dataframe(df.style.format('{:.3f}',subset=['precision','recall','f1','pr_auc'])); st.bar_chart(df[['precision','recall','f1','pr_auc']])
    st.caption('Rule PR-AUC is based on a binary score; model PR-AUC uses continuous anomaly probability.')
    if split is not None: st.dataframe(split,hide_index=True)
    a=table('top_anomalies')
    if a is not None:
        threshold=st.slider('Minimum model score',0.,1.,.5); st.dataframe(a[a.score>=threshold],hide_index=True); st.caption('Highest-scoring 500 held-out blocks only; not the full test population.')
elif page=='BGL alerts':
    st.subheader('Alert tags (– means no alert)'); bar('bgl_alerts','alert'); st.subheader('Severity'); bar('bgl_severity','severity')
elif page=='Performance':
    b=table('benchmark')
    if b is None or b.empty: st.info('Run scripts/benchmark.py to generate verified timings.'); st.stop()
    st.subheader('Median end-to-end runtime (seconds)'); med=b.groupby(['lines','engine']).seconds.median().unstack(); st.bar_chart(med); st.dataframe(b,hide_index=True)
    st.caption('Includes submission/startup and output writes. Same aggregation, alternating engine order; results verified.')
else:
    f=obj('fault')
    if f is None: st.info('Run the controlled fault experiment first.'); st.stop()
    st.json(f)
    for name in ['fault_before','fault_immediate','fault_during','fault_after','fsck_before','fsck_during','fsck_after']:
        path=A/(name+'.txt')
        if path.exists():
            with st.expander(name.replace('_',' ').title()): st.code(path.read_text())
