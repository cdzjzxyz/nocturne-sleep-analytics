FROM bitnamilegacy/spark:3.5.6-debian-12-r0

USER root
RUN pip install --no-cache-dir --root-user-action=ignore "pandas<3" pyspark2pmml
USER 1001
