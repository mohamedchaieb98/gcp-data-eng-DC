FROM gcr.io/dataflow-templates-base/java17-template-launcher-base:latest

ARG WORKDIR=/template
ARG MAIN_CLASS
WORKDIR ${WORKDIR}

COPY target/ingestion-pipelines-1.0.0-SNAPSHOT.jar ${WORKDIR}/ingestion-pipelines.jar

ENV FLEX_TEMPLATE_JAVA_MAIN_CLASS=${MAIN_CLASS}
ENV FLEX_TEMPLATE_JAVA_CLASSPATH=${WORKDIR}/ingestion-pipelines.jar

ENTRYPOINT ["/opt/google/dataflow/java_template_launcher"]
