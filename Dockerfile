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
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
USER spark
WORKDIR /opt/notebooks
