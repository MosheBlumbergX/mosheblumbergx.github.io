---
title: 'First Call: What a Kafka Client Sends Before Your Record'
description: 'A Java wire tap that decodes every frame between a real KafkaProducer and a Kafka 4.4.0 broker, byte by byte, against the 4.4 protocol spec.'
pubDate: 2026-12-16
tags: ['Kafka', 'Java', 'Kafka Protocol', 'Docker', 'KRaft']
status: 'completed'
repo: 'https://github.com/MosheBlumbergX/firstCall'
image: '/first-call.svg'
---

![A Java client and a Kafka broker with a wire tap between them, showing ApiVersions, Metadata, InitProducerId and Produce frames across two connections](/first-call.svg)

## Overview

You call `producer.send(...)` and 290 ms later the record is on a broker. Nothing
about that line tells you that the client has opened two TCP connections and
exchanged fourteen frames on the way.

Think of walking into an embassy abroad. Before you ask for anything, you check
which languages the staff speak and agree on one. Then you ask your question, and
the answer may send you to a different window. A Kafka client does exactly that:
it states which protocol version it speaks (`ApiVersions`), learns where to go
(`Metadata`), moves to the right window (a second connection) and only then hands
over the record (`Produce`).

This project puts a small decoding proxy between a real Java producer and a real
Kafka 4.4.0 broker, and prints every frame with the hex bytes next to the field
they encode.

## How it works

- **A broker that points back at the tap.** The broker advertises the proxy's
  address, so the client's second connection goes through the tap too.
- **A transparent proxy.** `WireTap` reassembles frames from the 4-byte size prefix
  and matches each response to its request by correlation id.
- **A decoder driven by the real library.** Header versions come from the client
  library's own `ApiKeys` table, so the tap never guesses whether a header is
  flexible.

```
 Java client (KafkaProducer 4.4.0)
        │  :19092
        ▼
 [ WireTap ]  hex + field name + value, per frame
        │  :9093
        ▼
 Kafka 4.4.0 broker (KRaft, Docker)
   advertised.listeners = localhost:19092
```

## What it demonstrates

- **No handshake before the first frame.** The first bytes on a new connection are
  an `ApiVersions` v5 request carrying `apache-kafka-java` and `4.4.0`.
- **The wrong-version fallback.** A hand-built `ApiVersions` v99 request (50 bytes,
  no client library) gets a 20-byte reply: error 35, in the oldest layout, listing
  what the broker does speak.
- **Pipelining.** Metadata and InitProducerId left the client before either was
  answered, and the responses came back in order.
- **Per-connection knowledge.** The second connection repeats `ApiVersions`, now
  with the cluster id and node id the client learned from Metadata.

## Technical details

- **Measured, not assumed.** One `send()` took 2 TCP connections and 14 frames:
  503 bytes up, 2,106 bytes down. The two 880-byte `ApiVersions` responses (77 API
  keys each) are 1,760 of those downstream bytes.
- **Stack.** Java 21, `kafka-clients` 4.4.0, `apache/kafka:4.4.0` in Docker Compose.
  Maven runs inside a container, so the host needs only Docker and a JDK.
- **Compact encoding.** Body strings carry their length plus one in a varint, while
  the header's `client_id` keeps a plain 2-byte length even in header v2.
- **Honest limits.** Plaintext only, Java client only. SASL, TLS and librdkafka
  clients were not tested.

## Challenges & lessons

1. **A future version still gets a v2 header.** My first hand-built v99 request used
   a v1 header and the broker closed the connection with a parse error. It reads
   any `ApiVersions` of version 3 or higher as header v2, because it cannot know a
   future layout before it has read the header.
2. **The response header never changes.** `ApiVersions` replies use header v0 even
   when the body is v5, so the error code always sits at the same offset. That is
   what lets a client understand "I do not speak that version".
3. **A health check can lie.** The first readiness loop asked the broker for its API
   versions from inside the container, got an error because the advertised address
   was the tap, and still carried on. Waiting for the broker's own start-up log
   line fixed it.
4. **A result I could not explain.** The broker advertises `Produce` from v0, while
   the 4.4 spec page documents it only from v3. The raw bytes confirm the
   advertisement. I did not test whether a v0 request would be accepted, so the
   page says so rather than guessing.
