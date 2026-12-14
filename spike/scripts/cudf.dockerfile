# Copyright (c) 2026 Beestream Ltd.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# Velox + cuDF build image for caprica: the N1-native dev image plus the CUDA toolkit only
# (Velox's own adapters image also adds cloud-storage SDKs we do not need).
# Build from the Velox checkout:  docker build -f ~/vx/scripts/cudf.dockerfile -t velox-dev:cudf-n1 ~/vx/velox
FROM velox-dev:centos9-n1
COPY scripts/setup-centos-adapters.sh /
ARG CUDA_VERSION=12.9
ENV CUDA_VERSION=${CUDA_VERSION} VELOX_CUDA_VERSION=${CUDA_VERSION}
RUN bash /setup-centos-adapters.sh install_cuda && dnf -y install libibverbs librdmacm && dnf clean all
ENV PATH=/usr/local/cuda/bin:${PATH} \
    NVIDIA_VISIBLE_DEVICES=all NVIDIA_DRIVER_CAPABILITIES="compute,utility" \
    CC=/opt/rh/gcc-toolset-14/root/bin/gcc CXX=/opt/rh/gcc-toolset-14/root/bin/g++ \
    CUDAHOSTCXX=/opt/rh/gcc-toolset-14/root/bin/g++
