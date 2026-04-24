FROM python:3.12-slim-trixie
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ENV UV_LINK_MODE=copy

RUN apt-get update && apt-get install -y tzdata && rm -rf /var/lib/apt/lists/*
ENV TZ=America/Los_Angeles
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

RUN apt-get update && \
    apt-get install -y binutils libproj-dev gdal-bin yq zip nodejs npm

RUN npm install --no-cache -g mapshaper@0.6.106

RUN mkdir -p /root/.dagster_home
ENV DAGSTER_HOME=/root/.dagster_home
COPY dagster.yaml /root/.dagster_home/dagster.yaml
