FROM apache/spark:3.5.1-python3

USER root

WORKDIR /workspace

COPY requirements.txt /tmp/requirements.txt

RUN python3 -m pip install --no-cache-dir --upgrade pip==24.3.1

RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

EXPOSE 8888