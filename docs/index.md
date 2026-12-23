---
layout: home

hero:
  name: "BRR"
  text: ""
  tagline: "Fast, read-only Valkey-compatible serving for large batch-computed datasets at 10× lower costs."
  image:
    src: /logo.svg
    alt: BRR logo
  actions:
    - theme: brand
      text: Quickstart
      link: /getting-started/quickstart
    - theme: alt
      text: Why brr?
      link: /overview
    - theme: alt
      text: Architecture
      link: /concepts/architecture

features:
  - title: Valkey-compatible read API
    details: GET, MGET, EXISTS, and cluster discovery for read-heavy workloads.
  - title: Cost-efficient at scale
    details: Serve datasets much larger than memory while retaining low latency.
  - title: Zero-downtime updates
    details: Continue serving reads while replacement snapshots download and activate; tune activation pacing for your workload.
---