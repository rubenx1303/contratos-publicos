# Imagen de trabajo: Spark 4.3 oficial + Delta Lake 4.5.
# Los jar de Delta se descargan aquí, al construir, para que los trabajos no
# dependan de Maven en cada ejecución.
FROM spark:4.3.0-scala2.13-java17-python3-ubuntu

USER root

ARG DELTA=4.5.0
RUN cd /opt/spark/jars \
 && curl -fsSLO https://repo1.maven.org/maven2/io/delta/delta-spark_2.13/${DELTA}/delta-spark_2.13-${DELTA}.jar \
 && curl -fsSLO https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA}/delta-storage-${DELTA}.jar

# PySpark ya viene en la imagen (/opt/spark/python): solo se añade el
# envoltorio de Python de Delta, sin dejar que reinstale PySpark.
RUN pip install --no-cache-dir --no-deps delta-spark==${DELTA} "importlib_metadata<=8.7.1" \
 && pip install --no-cache-dir "pytest>=8"

ENV PYTHONPATH=/app/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
    PYTHONUTF8=1 \
    TZ=Europe/Madrid

# El volumen del lago hereda el propietario de esta carpeta al crearse.
RUN mkdir -p /datos/lago /datos/crudo && chown -R spark:spark /datos

WORKDIR /app
USER spark
