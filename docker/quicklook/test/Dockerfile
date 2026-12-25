# 公開済みの necst イメージに、試したいブランチの中身と rsync を重ねる。試験用
FROM ghcr.io/necst-telescope/necst:v4.0.20
RUN apt-get update \
    && apt-get install -y --no-install-recommends rsync procps \
    && rm -rf /var/lib/apt/lists/*
COPY bin /root/ros2_ws/src/necst/bin
COPY necst /root/ros2_ws/src/necst/necst
COPY docker /root/ros2_ws/src/necst/docker
