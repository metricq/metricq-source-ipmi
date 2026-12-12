FROM python:3.13-slim-trixie AS builder

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    git \
    && rm -rf /var/lib/apt/lists/*

RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

COPY . /src
WORKDIR /src

RUN pip install --no-cache-dir .


FROM python:3.13-slim-trixie

# ipmi-sensors is called as a subprocess by the source
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    freeipmi-tools \
    && rm -rf /var/lib/apt/lists/*

RUN useradd -m metricq

COPY --from=builder /opt/venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

USER metricq
WORKDIR /home/metricq

ENTRYPOINT [ "metricq-source-ipmi" ]
