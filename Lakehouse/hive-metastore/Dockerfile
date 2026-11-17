FROM apache/hive:3.1.3

# Replace Hive's old JDBC driver, which does not support PostgreSQL SCRAM authentication.
USER root
RUN rm -f /opt/hive/lib/postgresql-9.4.1208.jre7.jar
COPY postgresql-42.7.5.jar /opt/hive/lib/postgresql-42.7.5.jar
RUN ln -s /opt/hadoop/share/hadoop/tools/lib/hadoop-aws-3.1.0.jar /opt/hive/lib/hadoop-aws-3.1.0.jar \
    && ln -s /opt/hadoop/share/hadoop/tools/lib/aws-java-sdk-bundle-1.11.271.jar /opt/hive/lib/aws-java-sdk-bundle-1.11.271.jar
USER hive
