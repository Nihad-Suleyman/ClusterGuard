"""Download official Loghub archives and extract only needed files."""
import pathlib, urllib.request, zipfile, shutil
ROOT=pathlib.Path(__file__).resolve().parents[1]/'data'
ROOT.mkdir(exist_ok=True)
for archive, wanted in [('HDFS_v1.zip',{'HDFS.log','anomaly_label.csv'}),('BGL.zip',{'BGL.log'})]:
    if all((ROOT/name).exists() for name in wanted): continue
    path=ROOT/archive
    if not path.exists():
        print('Downloading', archive,flush=True)
        tmp=path.with_suffix('.partial')
        urllib.request.urlretrieve('https://zenodo.org/records/8196385/files/'+archive+'?download=1',tmp)
        tmp.rename(path)
    with zipfile.ZipFile(path) as z:
        for name in wanted:
            members=[i for i in z.infolist() if pathlib.PurePosixPath(i.filename).name==name]
            if len(members)!=1: raise RuntimeError(f'Expected one {name}, got {len(members)}')
            with z.open(members[0]) as source, (ROOT/(name+'.partial')).open('wb') as out: shutil.copyfileobj(source,out)
            (ROOT/(name+'.partial')).rename(ROOT/name)
