import csv,resource,subprocess,sys,time
from pathlib import Path
if len(sys.argv)==1:
    lines=Path('historical-sample.txt').read_text().splitlines()
    with open('historical.tsv.part','w') as out:
        print('filename','zip_bytes','md5','raw_bytes','rows','download_verify_seconds','raw_parquet_bytes','raw_parquet_seconds','peak_worker_rss_KiB','sample_artifact_bytes',sep='\t',file=out)
        out.flush()
        for line in lines:
            subprocess.run([sys.executable,__file__,line],stdout=out,check=True)
    Path('historical.tsv.part').replace('historical.tsv')
else:
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pilot import fetch
    folder=Path('historical')
    result=fetch(sys.argv[1],folder)
    name,size,md5,rawbytes,rows,seconds=result
    begin=time.monotonic()
    parquet=folder/(name+'.parquet')
    schema=pa.schema([('raw_line',pa.binary())])
    with (folder/(name[:-4]+'.tsv')).open('rb') as src, pq.ParquetWriter(parquet,schema,compression='snappy') as writer:
        buf=[]
        for row in src:
            buf.append(row)
            if len(buf)==256:
                writer.write_table(pa.Table.from_arrays([pa.array(buf,type=pa.binary())],schema=schema))
                buf=[]
        if buf:
            writer.write_table(pa.Table.from_arrays([pa.array(buf,type=pa.binary())],schema=schema))
    assert pq.ParquetFile(parquet).metadata.num_rows==rows
    print(*result,parquet.stat().st_size,round(time.monotonic()-begin,4),resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,size+rawbytes+parquet.stat().st_size,sep='\t')
