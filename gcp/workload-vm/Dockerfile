ARG BASE_IMAGE=google/cloud-sdk:slim
FROM ${BASE_IMAGE}

# gcloud >= 592.0.0 images ship no system python3 and empty apt lists.
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv git ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*
ENV VENV=/opt/venv
RUN python3 -m venv $VENV
ENV PATH="$VENV/bin:$PATH"

WORKDIR /app
COPY ./app/requirements.txt .
RUN python3 -m pip install -r requirements.txt --require-hashes --no-deps

COPY gcp/workload-vm/start.sh start.sh
COPY gcp/workload-vm/main.sh main.sh
COPY gcp/settings.ini settings.ini

# Run the app
ENTRYPOINT ["./main.sh"]
