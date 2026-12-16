FROM apache/spark:3.5.6

USER root
WORKDIR /opt/app

COPY run.sh /opt/app/run.sh
COPY src /opt/app/src

RUN chmod 0755 /opt/app/run.sh \
    && mkdir -p /opt/ivy \
    && chown -R spark:spark /opt/app /opt/ivy

ENV PYTHONPATH=/opt/app/src \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python3

USER spark
