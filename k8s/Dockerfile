FROM --platform=linux/${TARGETARCH} registry.access.redhat.com/ubi10/ubi-minimal:latest AS base

ARG TARGETARCH

RUN mkdir /install
WORKDIR /install
RUN microdnf install -y \
        python3 \
        python3-devel \
        python3-pip \
        python3-setuptools \
        gcc \
        gcc-c++ \
        make \
        wget \
        jq \
        ca-certificates \
    && microdnf clean all

ENV PATH=/root/.local/bin:$PATH

COPY . /build/

# General requirements
ENV POETRY_VIRTUALENVS_IN_PROJECT=true
# Nothing runs pip in the runtime venv, and pip vendors an old setuptools that scanners flag.
ENV POETRY_VIRTUALENVS_OPTIONS_NO_PIP=true
RUN pip3 install --ignore-installed --user poetry==2.3.4

# Build medusa itself so we can add the executables in the final image
RUN cd /build && poetry build && poetry install --without test

# tini as PID 1 forwards kubelet's SIGTERM; -g sends it to the whole group, so Medusa gets it too.
# Then download the latest grpc_health_probe binary build for the correct architecture.
ARG TINI_VERSION=v0.19.0
RUN case "$TARGETARCH" in \
        amd64) TINI_SHA256=93dcc18adc78c65a028a84799ecf8ad40c936fdfc5f2a57b1acda5a8117fa82c ;; \
        arm64) TINI_SHA256=07952557df20bfd2a95f9bef198b445e006171969499a1d361bd9e6f8e5e0e81 ;; \
        *) echo "no tini checksum for $TARGETARCH" && exit 1 ;; \
    esac \
    && curl -fsSL --proto "=https" -o /install/tini "https://github.com/krallin/tini/releases/download/${TINI_VERSION}/tini-${TARGETARCH}" \
    && echo "${TINI_SHA256}  /install/tini" | sha256sum -c - \
    && chmod +x /install/tini \
    && curl -s https://api.github.com/repos/grpc-ecosystem/grpc-health-probe/releases/latest \
    | jq --arg TARGETARCH $TARGETARCH -r ' .assets[] | select(.name | contains("linux")) | select(.name | contains($TARGETARCH)) | .browser_download_url' \
    | xargs -I {} wget -qO/install/grpc_health_probe {} &&  chmod +x /install/grpc_health_probe

# The runtime root filesystem is ubi-micro plus only the packages Medusa runs with: no package manager,
# rpm, curl, jq or wget, and so none of their CVEs. Copying ubi-micro in first keeps its packages in the rpmdb.
FROM --platform=linux/${TARGETARCH} registry.access.redhat.com/ubi10/ubi-micro:latest AS micro
FROM --platform=linux/${TARGETARCH} registry.access.redhat.com/ubi10/ubi:latest AS rootfs
COPY --from=micro / /rootfs
# Only ensurepip uses the bundled pip wheel, and Medusa never creates a venv at runtime, so drop it.
RUN dnf install -y --installroot=/rootfs --releasever=10 --setopt=install_weak_deps=0 --nodocs \
        python3 \
        gawk \
        libstdc++ \
        ca-certificates \
    && dnf upgrade -y --installroot=/rootfs --releasever=10 --setopt=install_weak_deps=0 --nodocs \
    && dnf clean all --installroot=/rootfs \
    && rpm --root=/rootfs -e --nodeps python3-pip-wheel \
    && groupadd -R /rootfs -r cassandra --gid=999 \
    && useradd -R /rootfs -r -g cassandra --uid=999 --create-home cassandra

FROM --platform=linux/${TARGETARCH} registry.access.redhat.com/ubi10/ubi-micro:latest

COPY --from=rootfs /rootfs/ /
COPY --from=base /install/tini /usr/bin/tini
COPY --from=base /install/grpc_health_probe /bin/grpc_health_probe

USER cassandra
WORKDIR /home/cassandra

ENV DEBUG_VERSION 1
ENV DEBUG_SLEEP 0
ENV PATH=/home/cassandra/.local/bin:/home/cassandra/google-cloud-sdk/bin:/home/cassandra/bin:$PATH
ENV PYTHONPATH=/home/cassandra

COPY --from=base --chown=cassandra:cassandra /root/.local /home/cassandra/.local
COPY --from=base --chown=cassandra:cassandra /build/.venv /home/cassandra/.venv
COPY --from=base --chown=cassandra:cassandra /build/pyproject.toml /home/cassandra/pyproject.toml
COPY --chown=cassandra:cassandra medusa /home/cassandra/medusa
COPY --chown=cassandra:cassandra k8s/docker-entrypoint.sh /home/cassandra

RUN mkdir -p /home/cassandra/bin
COPY --chown=cassandra:cassandra k8s/medusa.sh /home/cassandra/bin/medusa

# Avoid Click locale errors when running medusa directly
ENV LC_ALL=C.UTF-8
ENV LANG=C.UTF-8

WORKDIR /home/cassandra

ENTRYPOINT ["/usr/bin/tini", "-g", "--", "/home/cassandra/docker-entrypoint.sh"]