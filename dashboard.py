"""ClusterGuard: offline experiment dashboard. Reads only generated artifacts."""
from pathlib import Path
import json
import pandas as pd
import streamlit as st
import altair as alt

A = Path(__file__).resolve().parent / 'artifacts'
st.set_page_config(page_title='ClusterGuard', page_icon='🛡️', layout='wide')
BLUE, TEAL, AMBER = '#3978C5', '#168C83', '#D79A35'
st.markdown('''<style>
.block-container {padding-top:2.2rem; max-width:1400px;}
[data-testid="stMetric"] {border:1px solid #94a3b84d; border-radius:12px; padding:16px;}
[data-testid="stSidebar"] {border-right:1px solid #94a3b84d;}
</style>''', unsafe_allow_html=True)

def table(name):
    p=A/(name+'.csv')
    return pd.read_csv(p) if p.exists() else pd.DataFrame()

def obj(name):
    p=A/(name+'.json')
    return json.loads(p.read_text()) if p.exists() else {}

def number(df,col):
    return int(df[col].iloc[0]) if not df.empty and col in df else None

def fmt(v): return f'{v:,}' if v is not None else '—'
def pct(v): return f'{v:.2%}' if v is not None else '—'
def display(df): st.dataframe(df,hide_index=True,use_container_width=True)
def missing(): st.info('No generated results available for this view. Run the relevant experiment first.')
def chart(c): st.altair_chart(c,use_container_width=True)
def title(s): st.subheader(s)
def download(df,name): st.download_button('Download CSV',df.to_csv(index=False),file_name=name+'.csv',mime='text/csv',key=name)
def bars(df,key,color=BLUE):
    if df.empty: missing(); return
    chart(alt.Chart(df).mark_bar(color=color,cornerRadiusEnd=4).encode(y=alt.Y(key+':N',sort='-x',title=None),x=alt.X('count:Q',title='Records'),tooltip=[key,alt.Tooltip('count:Q',format=',')]).properties(height=max(120,min(500,32*len(df)))))
def label(s): return s.replace('spark_','').replace('_',' ').title()

st.sidebar.title('ClusterGuard')
st.sidebar.caption('Distributed log intelligence')
page=st.sidebar.radio('Workspace',['System overview','Anomaly detection','BGL alerts','Performance','Learning curves','Fault tolerance'])
st.sidebar.divider()
st.sidebar.caption('Hadoop 3.4.1 · Spark 3.5.5 · YARN\n\nHistorical experiments, not live telemetry.')
st.sidebar.markdown('[HDFS console](http://localhost:9870) · [YARN console](http://localhost:8088)')
st.title(page)
st.caption('CLUSTERGUARD  /  INFT 4836  /  HISTORICAL EXPERIMENT RESULTS')
q=table('hdfs_quality'); m=table('matched_blocks'); metrics=obj('metrics'); selected=obj('selected_model'); bench=table('benchmark'); fault=obj('fault')
model=selected.get('model') or next((k for k in metrics if k!='rule_baseline'),None)
result=metrics.get(model,{})
if page=='System overview':
    cols=st.columns(4)
    cols[0].metric('HDFS messages',fmt(number(q,'lines')))
    cols[1].metric('Labeled blocks',fmt(number(m,'matched_blocks')))
    cols[2].metric('Test F1',pct(result.get('f1')))
    cols[3].metric('Outage integrity','Passed' if fault.get('identical_sha256') and fault.get('readable') else '—')
    left,right=st.columns([1,2])
    with left:
        title('Log severity'); levels=table('hdfs_levels'); bars(levels,'level')
        if not levels.empty: display(levels.assign(share=(levels['count']/levels['count'].sum()*100).round(2)))
    with right:
        title('Historical activity'); h=table('hdfs_hourly')
        if not h.empty:
            h['time']=pd.to_datetime(h.date.astype(str).str.zfill(6)+h.hour.astype(str).str.zfill(2),format='%y%m%d%H',errors='coerce')
            chart(alt.Chart(h).mark_area(line={'color':BLUE},color=BLUE,opacity=.16).encode(x=alt.X('time:T',title='Recorded time'),y=alt.Y('count:Q',title='Messages'),tooltip=[alt.Tooltip('time:T',format='%Y-%m-%d %H:%M'),alt.Tooltip('count:Q',format=',')]).properties(height=230))
        else: missing()
    title('Event explorer'); e=table('hdfs_events')
    if not e.empty:
        st.caption('Search the exported top 100 templates. Chart labels are shortened; hover for the full message.')
        query=st.text_input('Filter by event, component or severity')
        e=e[e.event.str.contains(query,case=False,regex=False,na=False)].sort_values('count',ascending=False)
        n=st.slider('Chart size',5,25,10)
        top=e.head(n).copy(); top['rank']=[f'{i+1:02d} · {v[:65]}' for i,v in enumerate(top.event)]
        chart(alt.Chart(top).mark_bar(color=BLUE).encode(y=alt.Y('rank:N',sort='-x',title=None,axis=alt.Axis(labelLimit=360)),x=alt.X('count:Q',title='Messages'),tooltip=['event:N',alt.Tooltip('count:Q',format=',')]).properties(height=max(160,30*len(top))))
        display(e); download(e,'filtered_events')
    else: missing()
    with st.expander('Data quality and matching'): display(q); display(m); display(table('unmatched_labels'))
elif page=='Anomaly detection':
    if not result: missing(); st.stop()
    st.caption(f'Selected on validation data: {label(model)} · score threshold {selected.get("threshold","—")}')
    for c,k in zip(st.columns(4),['precision','recall','f1','pr_auc']): c.metric(k.replace('_','-').upper(),pct(result.get(k)))
    left,right=st.columns(2)
    with left:
        title('Held-out confusion matrix')
        cm=pd.DataFrame([('Normal','Normal',result['tn']),('Normal','Anomaly',result['fp']),('Anomaly','Normal',result['fn']),('Anomaly','Anomaly',result['tp'])],columns=['Actual','Predicted','Count'])
        base=alt.Chart(cm).encode(x=alt.X('Predicted:N',sort=['Normal','Anomaly']),y=alt.Y('Actual:N',sort=['Normal','Anomaly']))
        chart((base.mark_rect().encode(color=alt.condition('datum.Actual === datum.Predicted',alt.value('#D1EDE5'),alt.value('#F9D9C6')),tooltip=['Actual','Predicted','Count'])+base.mark_text(fontSize=22,color='#182638').encode(text=alt.Text('Count:Q',format=','))).properties(height=235))
    with right:
        title('Rule baseline vs selected model')
        d=pd.DataFrame(metrics).T.rename_axis('model').reset_index(); d['model']=d.model.map(label)
        long=d.melt(id_vars='model',value_vars=['precision','recall','f1','pr_auc'],var_name='metric',value_name='value')
        chart(alt.Chart(long).mark_bar().encode(x=alt.X('metric:N',title=None),xOffset='model:N',y=alt.Y('value:Q',scale=alt.Scale(domain=[0,1]),axis=alt.Axis(format='%'),title='Score'),color=alt.Color('model:N',scale=alt.Scale(range=[AMBER,BLUE])),tooltip=['model','metric',alt.Tooltip('value:Q',format='.2%')]).properties(height=235))
    title('Validation model selection'); v=table('validation_models')
    if not v.empty: display(v.assign(model=v.model.map(label)).round(4))
    st.caption('Model and threshold chosen using validation only. PR-AUC is approximate; rule baseline uses a binary score. Weighted model scores are not calibrated probabilities.')
    title('Dataset split'); s=table('split_counts')
    if not s.empty: display(s.pivot(index='split',columns='status',values='count').reset_index())
    title('High-score block explorer'); a=table('top_anomalies')
    if not a.empty:
        st.caption('Only the exported 500 highest-scoring test blocks, not the complete test population. Filter does not change evaluated metrics.')
        query=st.text_input('Block identifier'); cutoff=st.slider('Minimum score',0.,1.,0.0,.01)
        a=a[a.block.astype(str).str.contains(query,regex=False)&(a.score>=cutoff)]
        display(a); download(a,'filtered_blocks')
elif page=='BGL alerts':
    a=table('bgl_alerts'); s=table('bgl_severity')
    st.caption('BGL alert tags are separate from HDFS block anomaly labels.')
    if not a.empty:
        alerts=a[a.alert!='-']; cols=st.columns(2); cols[0].metric('Exported alert records',fmt(int(alerts['count'].sum()))); cols[1].metric('Exported non-alert records',fmt(int(a.loc[a.alert=='-','count'].sum())))
        title('Most frequent alert tags'); bars(alerts.sort_values('count',ascending=False).head(15),'alert',AMBER); display(a); download(a,'bgl_alerts')
    else: missing()
    title('Severity distribution'); bars(s,'severity'); display(s)
elif page=='Performance':
    if bench.empty: missing(); st.stop()
    b=bench.copy(); b['verified_flag']=b.verified.astype(str).str.lower().eq('true')
    summary=b.groupby(['lines','engine']).seconds.agg(['mean','std','median','count']).reset_index(); summary['std']=summary['std'].fillna(0)
    pivot=summary.pivot(index='lines',columns='engine',values='mean'); largest=pivot.iloc[-1]; cols=st.columns(3)
    cols[0].metric('Verified runs',f'{b.verified_flag.sum()}/{len(b)}')
    if {'MapReduce','Spark'}.issubset(pivot.columns):
        cols[1].metric('Full-size speedup',f'{largest.MapReduce/largest.Spark:.2f}×'); cols[2].metric('Runtime reduction',pct(1-largest.Spark/largest.MapReduce))
    title('Mean end-to-end runtime'); colors=alt.Scale(domain=['MapReduce','Spark'],range=[AMBER,BLUE]); x=alt.X('lines:Q',scale=alt.Scale(type='log'),axis=alt.Axis(format='~s'),title='Input records (log scale)')
    chart(alt.Chart(summary).mark_line(point=True).encode(x=x,y=alt.Y('mean:Q',title='Seconds'),color=alt.Color('engine:N',scale=colors),tooltip=['lines','engine',alt.Tooltip('mean:Q',format='.2f'),alt.Tooltip('std:Q',format='.2f')]).properties(height=300))
    title('Throughput'); summary['throughput']=summary.lines/summary['mean']; chart(alt.Chart(summary).mark_line(point=True).encode(x=x,y=alt.Y('throughput:Q',title='Records / second'),color=alt.Color('engine:N',scale=colors),tooltip=['lines','engine',alt.Tooltip('throughput:Q',format=',.0f')]).properties(height=260))
    display(summary.round(3)); title('Individual measurements'); display(b.drop(columns='verified_flag')); download(bench,'benchmark')
    st.caption('Includes startup and output writes. Results apply to this workload and single-host Docker cluster; not a universal engine comparison.')
elif page=='Learning curves':
    d=table('learning_curve')
    if d.empty: missing(); st.stop()
    st.caption('Validation only · fixed threshold 0.95 · nested training subsets. The held-out test set was not used.')
    s=d.groupby('fraction',as_index=False).agg(training_blocks=('training_blocks','mean'),f1=('f1','mean'),pr_auc=('pr_auc','mean'),training_seconds=('training_seconds','mean'))
    s['pool_percent']=s.fraction*100
    full=s.iloc[-1]; small=s.iloc[(s.fraction-.1).abs().argmin()]
    cols=st.columns(3)
    cols[0].metric('10% pool validation F1',pct(small.f1))
    cols[1].metric('Full pool validation F1',pct(full.f1))
    cols[2].metric('Training time reduction',pct(1-small.training_seconds/full.training_seconds))
    title('Predictive performance versus training volume')
    long=s.melt(id_vars=['pool_percent','training_blocks'],value_vars=['f1','pr_auc'],var_name='metric',value_name='score')
    x=alt.X('pool_percent:Q',title='Training pool used (%)')
    chart(alt.Chart(long).mark_line(point=True).encode(x=x,y=alt.Y('score:Q',scale=alt.Scale(domain=[0,1]),axis=alt.Axis(format='%')),color='metric:N',tooltip=['pool_percent','training_blocks','metric',alt.Tooltip('score:Q',format='.2%')]).properties(height=280))
    title('Model fitting time')
    chart(alt.Chart(s).mark_line(point=True,color=BLUE).encode(x=x,y=alt.Y('training_seconds:Q',title='Seconds'),tooltip=['pool_percent',alt.Tooltip('training_seconds:Q',format='.2f')]).properties(height=240))
    display(d.round(4)); download(d,'learning_curve')
    st.caption('Single sampling repetition in the original experiment. Timing excludes preprocessing and evaluation; startup and warm-up can affect small runs. The original full-pool classifier remains the submitted model.')
else:
    if not fault: missing(); st.stop()
    cols=st.columns(4)
    for c,k,t in zip(cols,['dead_node_observed','readable','identical_sha256','read_seconds'],['Failure observed','File readable','Integrity preserved','Read during outage']): c.metric(t,(f'{fault[k]} s' if k=='read_seconds' else 'Yes' if fault[k] else 'No') if k in fault else '—')
    title('Controlled DataNode outage'); st.markdown('**Before:** three replicas  →  **During:** one DataNode stopped, alternative replica read  →  **Recovery:** node restarted')
    st.caption('Experimental sequence, not a live cluster status indicator. Container-level failure only; all nodes share one physical host.')
    title('SHA-256 verification'); st.code(str(fault.get('before_sha256','Unavailable'))); st.code(str(fault.get('during_sha256','Unavailable')))
    for name in ['fault_before','fault_immediate','fault_during','fault_after','fsck_before','fsck_during','fsck_after']:
        p=A/(name+'.txt')
        if p.exists():
            with st.expander(name.replace('_',' ').title()): st.code(p.read_text())
