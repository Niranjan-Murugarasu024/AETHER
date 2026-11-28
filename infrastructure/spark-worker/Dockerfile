FROM eclipse-temurin:17-jre-jammy AS java-runtime

FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}" \
    PIP_DISABLE_PIP_VERSION_CHECK=1

COPY --from=java-runtime /opt/java/openjdk /opt/java/openjdk

WORKDIR /workspace

COPY requirements.txt /tmp/requirements.txt

RUN java -version \
    && python --version \
    && python -m pip install --no-cache-dir \
        -r /tmp/requirements.txt

CMD ["sleep", "infinity"]
