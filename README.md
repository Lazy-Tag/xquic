# XQUIC for Amphi

This repository contains the modified XQUIC implementation
used in **Amphi: Resilient Short-Video Streaming Against
Swipes and Network Uncertainty (NSDI 2027)**.

Our implementation builds upon
[XQUIC](https://github.com/alibaba/xquic),
an open-source implementation of QUIC and HTTP/3
developed by Alibaba.

We extend XQUIC with Amphi's transport-layer mechanisms
to improve short-video streaming resilience.

## Modifications

Compared with the upstream implementation, this
repository includes:

- Reordering-aware multipath packet scheduling.
- Adaptive ACK path selection.
- Transport-layer interfaces for cross-layer
  coordination with XPlayer.

## Documentation

The original XQUIC README is retained in
[docs/README-XQUIC.md](./docs/README-XQUIC.md)
for reference.

Additional resources:

- [Upstream XQUIC Repository](https://github.com/alibaba/xquic)
- [Official XQUIC Documentation](https://doc.xquic.org.cn)

## License

This repository is distributed under the
[Apache License 2.0](./LICENSE).

## Acknowledgments

We thank the original XQUIC developers and contributors
for making their implementation publicly available.
