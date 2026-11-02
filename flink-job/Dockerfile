FROM ghcr.io/astral-sh/uv:0.10.2 AS uv

FROM flink:2.2.1-java17

# apache-flink 2.2.1 ships no linux/aarch64 wheel; on Apple Silicon pip builds it
# (and pemja) from source, which needs a compiler and JAVA_HOME.
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential \
 && rm -rf /var/lib/apt/lists/*

COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_LINK_MODE=copy \
    JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/venv/bin:$PATH
COPY flink-job/requirements.txt /tmp/requirements.txt
RUN uv venv /opt/venv --python 3.11 \
 && uv pip install --python /opt/venv/bin/python --no-cache -r /tmp/requirements.txt

# Checksum matches the .sha1 published on Maven Central.
ADD --chown=flink:flink --checksum=sha256:5605c691d11a501382c383fecba37a7a552467da5ab7ba904ef5d6f3d62c5616 \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar \
    /opt/flink/lib/
# The connector shades the Kafka client but not zstd-jni; without it the source fails on
# the generator's zstd-compressed batches (NoClassDefFoundError ZstdOutputStreamNoFinalizer).
ADD --chown=flink:flink --checksum=sha256:b6c3237e24b8252a5a9c3a0e1ae30ef8f323412e74bd358548b7a9e527d676df \
    https://repo1.maven.org/maven2/com/github/luben/zstd-jni/1.5.6-10/zstd-jni-1.5.6-10.jar \
    /opt/flink/lib/

# Owned by flink so the named volume mounted here inherits a writable owner.
RUN mkdir /flink-checkpoints && chown flink:flink /flink-checkpoints

COPY --chown=flink:flink contracts/contracts /opt/job/contracts
COPY --chown=flink:flink flink-job/job /opt/job/job
COPY --chown=flink:flink flink-job/submit.sh /opt/job/submit.sh
ENV PYTHONPATH=/opt/job
USER flink
