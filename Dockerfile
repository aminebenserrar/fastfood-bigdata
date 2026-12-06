ARG SPARK_IMAGE=ghcr.io/apache/spark-docker/spark:3.5.7-scala2.12-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-venv \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/jupyter \
    && /opt/jupyter/bin/pip install --no-cache-dir jupyterlab==4.4.10 \
    && mkdir -p /opt/notebooks /home/spark \
    && chown spark:spark /opt/notebooks /home/spark

ENV HOME=/home/spark
RUN /opt/jupyter/bin/pip install --no-cache-dir kafka-python==2.2.15 boto3==1.40.76 numpy==1.26.4
COPY scripts/download_jars.py /tmp/download_jars.py
RUN python3 /tmp/download_jars.py
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/extra-jars/graphframes-0.8.3-spark3.5-s_2.12.jar
USER spark
WORKDIR /opt/notebooks
