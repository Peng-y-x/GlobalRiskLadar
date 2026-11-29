from pathlib import Path
import hashlib, requests
root=Path('stream-deps');root.mkdir(exist_ok=True)
items=[('org.apache.spark','spark-sql-kafka-0-10_2.12','3.5.3'),('org.apache.spark','spark-token-provider-kafka-0-10_2.12','3.5.3'),('org.apache.kafka','kafka-clients','3.4.1'),('org.apache.commons','commons-pool2','2.11.1')]
for group,name,v in items:
    file=f'{name}-{v}.jar'
    url=f'https://repo.maven.apache.org/maven2/{group.replace(".","/")}/{name}/{v}/{file}'
    r=requests.get(url,timeout=45);r.raise_for_status()
    checksum=requests.get(url+'.sha1',timeout=25);checksum.raise_for_status()
    assert hashlib.sha1(r.content).hexdigest()==checksum.text.strip()
    (root/file).write_bytes(r.content)
    print(file,hashlib.sha256(r.content).hexdigest())
