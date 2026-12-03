# VERSION 1.10.2
# AUTHOR: Thiago Cordon Rodrigues
# DESCRIPTION: Airflow container with JAVA 8 and SPARK binaries
# BUILD: docker build --rm -t docker-airflow-spark:latest .
# BASED ON: https://github.com/puckel/docker-airflow

# stretch debian version allows JAVA JDK 8
FROM python:3.10-bookworm
LABEL maintainer="cordon-thiago"

# Never prompts the user for choices on installation/configuration of packages
ENV DEBIAN_FRONTEND noninteractive

# — disable “Valid‑Until” checks on old repo metadata
RUN echo 'Acquire::Check-Valid-Until "false";' \
     > /etc/apt/apt.conf.d/99no-check-valid-until
 
# — rewrite sources to archive.debian.org

RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq-dev libpq5 \
    && ldconfig \
    && rm -rf /var/lib/apt/lists/*


RUN set -ex \
    && buildDeps=' \
        freetds-dev \
        libkrb5-dev \
        libsasl2-dev \
        libssl-dev \
        libffi-dev \
        git \
    ' \
    && apt-get update -yqq \
    && apt-get upgrade -yqq \
    && apt-get install -yqq --no-install-recommends \
        $buildDeps \
        freetds-bin \
        build-essential \
        default-libmysqlclient-dev \
        apt-utils \
        curl \
        cmake
RUN git clone https://github.com/abseil/abseil-cpp.git /tmp/abseil-cpp && \
    cd /tmp/abseil-cpp && \
    mkdir build && cd build && \
    cmake -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
          -DCMAKE_CXX_STANDARD=17 \
          -DABSL_BUILD_TESTING=OFF \
          -DABSL_USE_GOOGLETEST_HEAD=OFF \
          -DCMAKE_INSTALL_PREFIX=/usr \
          .. && \
    make -j$(nproc) && \
    make install && \
    rm -rf /tmp/abseil-cpp    

ENV TERM linux

# Airflow
ARG AIRFLOW_VERSION=2.7.1
ARG AIRFLOW_HOME=/usr/local/airflow
ARG AIRFLOW_DEPS=""
ARG PYTHON_DEPS=""
ARG SPARK_VERSION="3.0.1"
ARG HADOOP_VERSION="2.7"
ENV AIRFLOW_GPL_UNIDECODE yes
ENV AIRFLOW_HOME=${AIRFLOW_HOME}

# Define en_US.
ENV LANGUAGE en_US.UTF-8
ENV LANG en_US.UTF-8
ENV LC_ALL en_US.UTF-8
ENV LC_CTYPE en_US.UTF-8
ENV LC_MESSAGES en_US.UTF-8

COPY requirements.txt /requirements.txt

RUN set -ex \
    && buildDeps=' \
        freetds-dev \
        libkrb5-dev \
        libsasl2-dev \
        libssl-dev \
        libffi-dev \
        git \
    ' \
    && apt-get update -yqq \
    && apt-get upgrade -yqq \
    && apt-get install -yqq --no-install-recommends \
        $buildDeps \
        freetds-bin \
        build-essential \
        default-libmysqlclient-dev \
        apt-utils \
        curl \
        rsync \
        locales \
        iputils-ping \
        telnet \
        wget \
        cmake \
        libre2-dev \
        pybind11-dev \
        pkg-config \
    && sed -i 's/^# en_US.UTF-8 UTF-8$/en_US.UTF-8 UTF-8/g' /etc/locale.gen \
    && locale-gen \
    && update-locale LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8 \
    && useradd -ms /bin/bash -d ${AIRFLOW_HOME} airflow \
    && pip install --upgrade pip \
    && pip install -U pip setuptools wheel \
    && pip install --no-cache-dir \
        --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.7.1/constraints-3.10.txt \
        -r requirements.txt \
    && pip install --no-cache-dir --no-deps pyspark==3.0.1 py4j==0.10.9 \
    && if [ -n "${PYTHON_DEPS}" ]; then pip install ${PYTHON_DEPS}; fi \
    && apt-get purge --auto-remove -yqq $buildDeps \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf \
        /var/lib/apt/lists/* \
        /tmp/* \
        /var/tmp/* \
        /usr/share/doc \
        /usr/share/doc-base \
    && python --version \
    && pip freeze

###############################
## Begin JAVA installation
###############################
# Java is required in order to spark-submit work
# Install OpenJDK‑8 headless (from archive.debian.org)
RUN apt-get update && apt-get install -y wget tar \
    && wget https://github.com/adoptium/temurin8-binaries/releases/download/jdk8u372-b07/OpenJDK8U-jdk_x64_linux_hotspot_8u372b07.tar.gz \
    && tar -xzf OpenJDK8U-jdk_x64_linux_hotspot_8u372b07.tar.gz -C /opt/ \
    && rm OpenJDK8U-jdk_x64_linux_hotspot_8u372b07.tar.gz \
    && ln -s /opt/jdk8u372-b07 /opt/java-8

# Setup JAVA_HOME
ENV JAVA_HOME=/opt/java-8
RUN export JAVA_HOME
RUN export PATH=$JAVA_HOME/bin:$PATH
###############################
## Finish JAVA installation
###############################

COPY entrypoint.sh /entrypoint.sh
COPY config/airflow.cfg ${AIRFLOW_HOME}/airflow.cfg

###############################
## SPARK files and variables  
###############################
ENV SPARK_HOME /usr/local/spark

# Spark submit binaries and jars (Spark binaries must be the same version of spark cluster)
RUN cd "/tmp" && \
        wget --no-verbose "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" && \
        tar -xvzf "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" && \
        mkdir -p "${SPARK_HOME}/bin" && \
        mkdir -p "${SPARK_HOME}/assembly/target/scala-2.12/jars" && \
        cp -a "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}/bin/." "${SPARK_HOME}/bin/" && \
        cp -a "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}/jars/." "${SPARK_HOME}/assembly/target/scala-2.12/jars/" && \
        rm "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz"

# Create SPARK_HOME env var
RUN export SPARK_HOME
ENV PATH $PATH:/usr/local/spark/bin
###############################
## Finish SPARK files and variables
###############################

RUN chown -R airflow: ${AIRFLOW_HOME}
RUN chmod +x entrypoint.sh

EXPOSE 8080 5555 8793

USER airflow
WORKDIR ${AIRFLOW_HOME}
ENTRYPOINT ["/entrypoint.sh"]
CMD ["webserver"] # set default arg for entrypoint