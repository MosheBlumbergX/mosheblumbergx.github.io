---
title: 'Kafka Retention: Why Records Outlive retention.ms'
description: 'A Docker demo on Confluent Platform 8.3 that reproduces why Kafka records stay readable after retention has lapsed: active segments, future-dated timestamps and compact-to-delete.'
pubDate: 2026-12-09
tags: ['Kafka', 'Confluent Platform', 'Docker', 'Python', 'KRaft']
status: 'completed'
repo: 'https://github.com/MosheBlumbergX/kafkaRetention'
image: '/kafka-retention.svg'
---

![Kafka log segments with a 30 second retention: the active segment and a future-dated segment survive the cleaner](/kafka-retention.svg)

## Overview

You set `retention.ms` to 30 seconds, wait a minute, and consume from the start of
the topic. The first record is still there. You wait two minutes and it is *still*
there. Nothing is broken.

Think of a filing room with a shredder that only takes whole boxes. A box is only
shredded once the *newest* paper in it is older than the limit, and the box you are
still filling is never shredded at all. Kafka works the same way: it deletes whole
**log segments**, never individual records. This project reproduces, on a laptop and
with numbers, the situations where a segment cannot be deleted yet.

## How it works

- **One broker in Docker:** `cp-server` 8.3.0 in KRaft mode, with the retention
  check interval cut to 5 s so results appear in seconds, not minutes.
- **Four Python scenarios** change topic configs through the AdminClient, produce
  records, and poll until the data is gone, printing a timeline.
- **`kafka-dump-log`** shows the real segment files and their timestamps.

```
make up ──► broker (KRaft, retention check every 5 s)
make demo ─► scenario 1  active segment      ─┐
             scenario 2  future timestamp     ├─► timeline + segment dump
             scenario 3  compact then delete  │   logs/demo-run.log
             scenario 4  cleaner flag        ─┘
```

## What it demonstrates

- **Active segment:** an idle topic is cleaned, but a topic with a trickle of writes
  kept its first record readable for **111 s** against a 30 s retention.
- **Future-dated timestamp:** one record stamped a year ahead pinned its segment, so
  nothing was deleted in 90 s. Three fixes are tested: `kafka-delete-records`,
  `LogAppendTime`, and `message.timestamp.after.max.ms`.
- **Compact then delete:** compaction merges old and fresh records into one segment,
  so hour-old data stayed readable 110 s after the switch (predicted 106 s).
- **`confluent.log.cleaner.timestamp.validation.enable`:** tested on the produce and
  cleaner paths, with no observable effect either way.

## Technical details

- **Stack:** Docker Compose, Confluent Platform 8.3.0 (Apache Kafka 4.3), Python with
  `confluent-kafka`, a Makefile for `up`, `demo`, `down`.
- **Version history matters:** KIP-937 added `message.timestamp.after.max.ms` with an
  unlimited default; KIP-1030 made it one hour from Kafka 4.0. The demo shows the
  default rejecting a year-ahead record, then uses a permissive setting to reproduce
  the older behaviour.
- **Honest limits:** one broker, one record shape, 5 s check interval instead of the
  default 5 minutes.

## Challenges & lessons

1. **A single broker needs replication factor 1 for system topics.** With the
   defaults, `cp-server` exits after about 10 minutes because the licence topic
   cannot be created. Three settings fix it.
2. **Admin tools inside the container use a different address.** `localhost:29092`
   failed silently and made early results invalid; in-container tools need
   `broker:29092`.
3. **The roll decision uses record timestamps.** A future-dated first record stopped
   `segment.ms` rolling at all: the control rolled into three segments, the
   future-dated topic stayed in one.
4. **Segment size has a floor.** `segment.bytes` below 1 MiB is rejected, so the
   cleaner test pads records to about 600 KB.
