# syntax=docker/dockerfile:1
FROM alpine:3.24.4@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS base
# The UID/GID of the unprivileged user. Changing it at build time is still possible
# via `--build-arg WORKER_USER_ID=...`.
ARG WORKER_USER_ID=5555
ENV APP_USER=worker \
    APP_USER_ID=${WORKER_USER_ID} \
    WORK_DIR=/app \
    VIRTUAL_ENV=/opt/venv \
    PYTHON_VERSION=3.14.10 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
ENV PATH="$VIRTUAL_ENV/bin:$PATH"

# Minimal Python from Alpine's repos (shared by all stages), pinned via apk's
# fuzzy match ("~="): 3.14 -> any 3.14.x, 3.14.2 -> 3.14.2-rN only.
# PYTHON_VERSION is bumped to the latest patch by the "Update Python version" workflow.
# The venv symlinks to /usr/bin/python3, so every stage needs this same package.
RUN apk --no-cache upgrade \
    && apk --no-cache add "python3~=${PYTHON_VERSION}"

# ============================================
# Stage 1: Build stage
# ============================================
FROM base AS builder
ARG TARGETPLATFORM

# Install build dependencies. All dependencies are either pure Python or have
# prebuilt musl wheels, except for asyncpg on 32-bit ARM: it only ships musl wheels
# for x86_64 and aarch64, so its C extension is compiled from the sdist there.
# No Rust toolchain is needed, because pydantic-core has a musllinux armv7l wheel,
# which pip also picks for linux/arm/v6.
RUN if [ "$TARGETPLATFORM" = "linux/arm/v6" ] || [ "$TARGETPLATFORM" = "linux/arm/v7" ]; then \
        BUILD_DEPS="gcc musl-dev python3-dev"; \
    fi \
    && apk add --no-cache py3-pip ${BUILD_DEPS}

# Create virtual environment WITHOUT pip/setuptools. Packages are installed from
# the builder's system pip via `pip --python`, so the venv never contains pip.
RUN python3 -m venv --without-pip $VIRTUAL_ENV

# Install the runtime dependencies first, so this layer stays cached as long as the
# project metadata does not change. The dependencies are declared in pyproject.toml.
# The project contains no Python modules (`py-modules = []`), so installing it only
# installs its dependencies. There is no git metadata here for setuptools-scm, and the
# version of this metadata-only package does not matter, so it gets a fixed placeholder.
# Using the real version here would rebuild this layer for every commit. README.md
# is left out on purpose: setuptools only warns that the description is missing, and
# editing the README does not invalidate this layer. The project is installed from
# outside of WORK_DIR to keep the build artefacts out of the application folder.
# `pip check` fails the build if the installed packages are inconsistent.
COPY pyproject.toml /tmp/project/
RUN --mount=type=cache,target=/root/.cache/pip,sharing=locked \
    SETUPTOOLS_SCM_PRETEND_VERSION=0.0.0 pip --python $VIRTUAL_ENV/bin/python install /tmp/project \
    && pip --python $VIRTUAL_ENV/bin/python check

# Application code
COPY . ${WORK_DIR}
WORKDIR ${WORK_DIR}

# The version of the logger, e.g. 1.5.0 or 1.5.1.dev3. The CI/CD pipeline derives it from the git tags with
# setuptools-scm. The build context contains no git metadata, so it is passed as a build argument.
ARG VERSION=unknown
RUN printf '__version__ = "%s"\n' "${VERSION}" > _version.py

# ============================================
# Stage 2: Test stage
# ============================================
FROM builder AS test

# Test the code against the venv in a copy, so pytest never lands in the
# production image. Runs once per target platform.
RUN --mount=type=cache,target=/root/.cache/pip,sharing=locked \
    cp -a $VIRTUAL_ENV /tmp/venv-test \
    && pip --python /tmp/venv-test/bin/python install --group test \
    && /tmp/venv-test/bin/python -m pytest --exitfirst \
    && touch /tmp/tests-passed

# ============================================
# Stage 3: Production stage
# ============================================
FROM base AS prod
LABEL maintainer="Patrick Baus <patrick.baus@physik.tu-darmstadt.de>" \
      description="Kraken sensor data aggregator."

ENV DATABASE_PORT=5432

# Add an unprivileged user with a fixed UID/GID (useful for mounted secrets)
RUN addgroup -g ${APP_USER_ID} ${APP_USER} \
    && adduser -D -u ${APP_USER_ID} -G ${APP_USER} ${APP_USER}

# Only build the production image if the tests passed
COPY --from=test /tmp/tests-passed /tmp/tests-passed
# Copy virtual environment from builder
COPY --from=builder $VIRTUAL_ENV $VIRTUAL_ENV
# Copy application code (without tests and repository metadata)
COPY --chown=${APP_USER}:${APP_USER} --from=builder \
     --exclude=tests --exclude=.git --exclude=.github \
     ${WORK_DIR} ${WORK_DIR}
WORKDIR ${WORK_DIR}

# Switch to non-root user
USER ${APP_USER}

CMD ["python3", "-OO", "/app/database_logger.py"]

# ============================================
# Stage 4: Development builder stage
# ============================================
FROM builder AS builder_dev

RUN --mount=type=cache,target=/root/.cache/pip,sharing=locked \
    apk add --no-cache git \
    && pip --python $VIRTUAL_ENV/bin/python install --group dev

# ============================================
# Stage 5: Development stage
# ============================================
FROM base AS dev

ENV DATABASE_PORT=5432

RUN apk add --no-cache git \
    && addgroup -g ${APP_USER_ID} ${APP_USER} \
    && adduser -D -u ${APP_USER_ID} -G ${APP_USER} ${APP_USER}

# Copy virtual environment from builder
COPY --from=builder_dev $VIRTUAL_ENV $VIRTUAL_ENV
# Copy application code
COPY --chown=${APP_USER}:${APP_USER} --from=builder_dev ${WORK_DIR} ${WORK_DIR}
WORKDIR ${WORK_DIR}

# Switch to non-root user
USER ${APP_USER}

CMD ["python3", "/app/database_logger.py"]

# ============================================
# Default target: production
# ============================================
FROM prod
