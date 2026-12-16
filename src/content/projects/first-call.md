---
title: 'First Call: What a Kafka Client Sends Before Your Record'
description: 'A Java wire tap that decodes every frame between a real KafkaProducer and a three-broker Kafka 4.4.0 cluster, byte by byte, against the 4.4 protocol spec.'
pubDate: 2026-12-16
tags: ['Kafka', 'Java', 'Kafka Protocol', 'Docker', 'KRaft']
status: 'completed'
repo: 'https://github.com/MosheBlumbergX/firstCall'
image: '/first-call.svg'
---

![A Java client, a wire tap and three Kafka brokers, with ApiVersions, Metadata and Produce frames going to each partition leader](/first-call.svg)

## Overview

You call `producer.send(...)` and a quarter of a second later the record is on a
broker. Nothing about that line tells you that the client has opened four TCP
connections and exchanged twenty frames on the way.

Think of walking into an embassy abroad. Before you ask for anything, you check
which languages the staff speak and agree on one. Then you ask your question, and
the answer sends you to a different window, because the person who handles your
case sits somewhere else. A Kafka client does exactly that: it states which
protocol version it speaks (`ApiVersions`), learns where everyone sits
(`Metadata`), walks to the right window for each partition (more connections) and
only then hands over the record (`Produce`).

This project puts a small decoding proxy between a real Java producer and a real
three-broker Kafka 4.4.0 cluster, and prints every frame with the hex bytes next
to the field they encode.

## How it works

- **One tap port per broker.** Each broker advertises its own tap port, so every
  connection the client opens crosses the tap. A second `INTERNAL` listener carries
  broker-to-broker traffic and bypasses it.
- **A transparent proxy.** `WireTap` reassembles frames from the 4-byte size prefix
  and matches each response to its request by correlation id.
- **A decoder driven by the real library.** Header versions come from the client
  library's own `ApiKeys` table, so the tap never guesses whether a header is
  flexible.

```
                       +--> :19092 --> broker 1
 Java client           |
 KafkaProducer 4.4.0 --+--> :19093 --> broker 2     wire tap: hex + field + value
 bootstrap = :19092    |
                       +--> :19094 --> broker 3
 topic first-call: 3 partitions, replication factor 3
```

## What it demonstrates

- **No handshake before the first frame.** The first bytes on every new connection
  are an `ApiVersions` v5 request carrying `apache-kafka-java` and `4.4.0`.
- **The wrong-version fallback.** A hand-built `ApiVersions` v99 request (50 bytes,
  no client library) gets a 20-byte reply: error 35, in the oldest layout, listing
  what the broker does speak.
- **Bootstrap is only a door.** Metadata names all three brokers and, per
  partition, the leader and replicas. Partition 0 is led by broker 2, so the
  client opened a new connection there and sent `Produce` to it. Partitions 1 and
  2 went to brokers 3 and 1.
- **Per-connection knowledge.** Every new connection repeats `ApiVersions`, now
  with the cluster id and the node id the client expects at the other end.
- **Pipelining.** Metadata and InitProducerId left the client before either was
  answered, and the responses came back in order.

## Technical details

- **Measured, not assumed.** On a fresh cluster, 3 records took 4 TCP connections
  and 20 frames: 904 bytes up, 4,037 bytes down. The four 880-byte `ApiVersions`
  responses (77 API keys each) are 3,520 of those downstream bytes.
- **Stack.** Java 21, `kafka-clients` 4.4.0, three `apache/kafka:4.4.0` KRaft
  brokers in Docker Compose. Maven runs inside a container, so the host needs only
  Docker and a JDK.
- **Compact encoding.** Body strings carry their length plus one in a varint, while
  the header's `client_id` keeps a plain 2-byte length even in header v2.
- **Honest limits.** Plaintext only, Java client only, producer only. SASL, TLS,
  librdkafka clients and consumers were not tested.

## Challenges & lessons

1. **A future version still gets a v2 header.** My first hand-built v99 request used
   a v1 header and the broker closed the connection with a parse error. It reads
   any `ApiVersions` of version 3 or higher as header v2, because it cannot know a
   future layout before it has read the header.
2. **The response header never changes.** `ApiVersions` replies use header v0 even
   when the body is v5, so the error code always sits at the same offset. That is
   what lets a client understand "I do not speak that version".
3. **A fresh cluster says "not yet".** Straight after start-up the first
   `InitProducerId` came back as error 14, `COORDINATOR_LOAD_IN_PROGRESS`, and the
   client asked again on its next connection. A minute later the same run was two
   frames shorter. I did not confirm the cause in the broker logs.
4. **One advertised address is not enough.** The brokers must reach each other on a
   different listener from the one the client uses, because the client-facing
   address points at the tap and means nothing inside the Docker network.
5. **A result I could not explain.** The broker advertises `Produce` from v0, while
   the 4.4 spec page documents it only from v3. The raw bytes confirm the
   advertisement. I did not test whether a v0 request would be accepted, so the
   page says so rather than guessing.
