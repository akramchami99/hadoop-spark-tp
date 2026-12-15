FROM apache/spark:3.5.7-python3
USER root
RUN pip3 install --no-cache-dir kafka-python==2.3.3 requests hdfs==2.7.3 jupyterlab==4.2.5 streamlit==1.40.1 plotly==5.24.1 pandas==2.0.3
RUN pip3 install --no-cache-dir packaging==24.2
RUN mkdir -p /home/jovyan/work && chown -R spark:spark /home/jovyan
ENV HOME=/home/jovyan PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip PYSPARK_PYTHON=python3
RUN python3 - <<'PY'
from urllib.request import urlretrieve
for group, name, version in [
    ('org/apache/spark','spark-sql-kafka-0-10_2.12','3.5.7'),
    ('org/apache/spark','spark-token-provider-kafka-0-10_2.12','3.5.7'),
    ('org/apache/kafka','kafka-clients','3.4.1'),
    ('org/apache/commons','commons-pool2','2.11.1')]:
    jar = f'{name}-{version}.jar'
    urlretrieve(f'https://repo.maven.apache.org/maven2/{group}/{name}/{version}/{jar}', '/opt/spark/jars/'+jar)
PY
USER spark
WORKDIR /home/jovyan/work
