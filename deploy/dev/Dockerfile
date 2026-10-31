# The image of the CSI driver: backreel-csi, backreel-agent, and what formats and mounts
# a disk. Made from binaries built beforehand by build-csi.sh; backreel-agent is linked to
# the glibc of Ubuntu 24.04.
FROM ubuntu:24.04@sha256:fe81560990fae86dc4743202b2cb4d3df98d0bcf949173cecef15ce1127ef852
COPY backreel-csi backreel-agent /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/backreel-csi"]
