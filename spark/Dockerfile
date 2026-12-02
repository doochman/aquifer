FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu

# Spark 4.1 is the engine of Databricks Runtime 18 LTS, so code written here is code Databricks runs. This adds what
# that runtime ships and the base image lacks: Delta Lake, the Unity Catalog connector, S3A for MinIO and the Kafka
# source. Every jar is pinned by SHA-256 in jars.lock (lock_jars.py in ../databricks rewrites it on a bump).
USER root
COPY jars.lock /tmp/jars.lock
RUN set -eu; \
    cd /opt/spark/jars; \
    while read -r sum path; do \
      curl -fsSLo "$(basename "$path")" "https://repo1.maven.org/maven2/$path"; \
      echo "$sum  $(basename "$path")" | sha256sum -c --quiet -; \
    done < /tmp/jars.lock; \
    rm /tmp/jars.lock

# The Spark Connect client, `spark-pipelines` and the Delta cross-check need these on the image's Python.
COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir --no-deps -r /tmp/requirements.txt && rm /tmp/requirements.txt
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY entrypoint.sh /opt/spark/entrypoint-aquifer.sh
RUN chmod 755 /opt/spark/entrypoint-aquifer.sh
USER spark
WORKDIR /opt/spark/work-dir
ENTRYPOINT ["/opt/spark/entrypoint-aquifer.sh"]
